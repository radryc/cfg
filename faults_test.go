package cfg

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/radryc/kvs/pkg/kvsapi"
)

// faultStore wraps memStore and lets individual tests inject failures for
// specific logical paths. It is used to exercise the error branches in
// store.go and index.go without a real KVS backend.
type faultStore struct {
	*memStore

	readFileHook func(path string) error
	statHook     func(path string) error
	listDirHook  func(dir string) error
	upsertHook   func(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error)
	deleteHook   func(ctx context.Context, batch kvsapi.DeleteBatch) (kvsapi.BatchRevision, error)
}

func newFaultStore() *faultStore {
	return &faultStore{memStore: newMemStore()}
}

func (f *faultStore) ReadFile(ctx context.Context, logicalPath string) ([]byte, error) {
	if f.readFileHook != nil {
		if err := f.readFileHook(logicalPath); err != nil {
			return nil, err
		}
	}
	return f.memStore.ReadFile(ctx, logicalPath)
}

func (f *faultStore) Stat(ctx context.Context, logicalPath string) (kvsapi.FileInfo, error) {
	if f.statHook != nil {
		if err := f.statHook(logicalPath); err != nil {
			return kvsapi.FileInfo{}, err
		}
	}
	return f.memStore.Stat(ctx, logicalPath)
}

func (f *faultStore) ListDir(ctx context.Context, logicalDir string) ([]kvsapi.DirEntry, error) {
	if f.listDirHook != nil {
		if err := f.listDirHook(logicalDir); err != nil {
			return nil, err
		}
	}
	return f.memStore.ListDir(ctx, logicalDir)
}

func (f *faultStore) UpsertFiles(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
	if f.upsertHook != nil {
		return f.upsertHook(ctx, batch)
	}
	return f.memStore.UpsertFiles(ctx, batch)
}

func (f *faultStore) DeletePaths(ctx context.Context, batch kvsapi.DeleteBatch) (kvsapi.BatchRevision, error) {
	if f.deleteHook != nil {
		return f.deleteHook(ctx, batch)
	}
	return f.memStore.DeletePaths(ctx, batch)
}

func newFaultTestStore(t *testing.T, maxHot int) (*CfgStore, *faultStore) {
	t.Helper()
	backing := newFaultStore()
	store, err := New(context.Background(), backing, Config{
		MaxHotVersions: maxHot,
		ArchiveDir:     t.TempDir(),
		EncryptionKey:  randomKey(t),
		Storage:        StorageConfig{Type: StorageTypeLocal},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return store, backing
}

func isIndexBatch(batch kvsapi.MutationBatch) bool {
	for _, w := range batch.Writes {
		if strings.HasSuffix(w.LogicalPath, "/_index") {
			return true
		}
	}
	return false
}

func seedIndex(t *testing.T, store *memStore, product string, idx *VersionIndex) {
	t.Helper()
	if err := saveIndex(context.Background(), store, "/cfg", product, idx, ""); err != nil {
		t.Fatalf("seed index: %v", err)
	}
}

func TestPushVersionWriteAndIndexFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("kvs write error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 3)
		fault.upsertHook = func(context.Context, kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			return kvsapi.BatchRevision{}, errors.New("write failed")
		}
		if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err == nil {
			t.Fatal("PushVersion succeeded despite a KVS write error")
		}
	})

	t.Run("index read error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 3)
		fault.readFileHook = func(path string) error {
			if strings.HasSuffix(path, "/_index") {
				return errors.New("index read failed")
			}
			return nil
		}
		if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err == nil {
			t.Fatal("PushVersion succeeded despite an index read error")
		}
	})

	t.Run("conflict retry succeeds", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 3)
		conflicts := 0
		fault.upsertHook = func(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			if isIndexBatch(batch) && conflicts < 2 {
				conflicts++
				return kvsapi.BatchRevision{}, kvsapi.ErrConflict
			}
			return fault.memStore.UpsertFiles(ctx, batch)
		}
		if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err != nil {
			t.Fatalf("PushVersion with retryable conflicts: %v", err)
		}
		if conflicts != 2 {
			t.Fatalf("index conflicts = %d, want 2", conflicts)
		}
		versions, err := store.ListProductVersions(ctx, "demo")
		if err != nil || len(versions) != 1 {
			t.Fatalf("versions after retry = %+v, %v", versions, err)
		}
	})

	t.Run("conflict exhaustion", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 3)
		fault.upsertHook = func(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			if isIndexBatch(batch) {
				return kvsapi.BatchRevision{}, kvsapi.ErrConflict
			}
			return fault.memStore.UpsertFiles(ctx, batch)
		}
		if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err == nil {
			t.Fatal("PushVersion succeeded despite exhausted CAS retries")
		}
	})

	t.Run("index save non-conflict error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 3)
		fault.upsertHook = func(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			if isIndexBatch(batch) {
				return kvsapi.BatchRevision{}, errors.New("index write failed")
			}
			return fault.memStore.UpsertFiles(ctx, batch)
		}
		if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err == nil {
			t.Fatal("PushVersion succeeded despite an index write error")
		}
	})

	t.Run("compaction failure is non-fatal", func(t *testing.T) {
		store, _ := newFaultTestStore(t, 1)
		notADir := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		store.archiver.config.ArchiveDir = notADir
		if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err != nil {
			t.Fatalf("first PushVersion: %v", err)
		}
		// The second push exceeds MaxHotVersions and triggers compaction, whose
		// failure must not fail the push itself.
		if err := store.PushVersion(ctx, "demo", "sha2", map[string][]byte{"a.conf": []byte("b")}); err != nil {
			t.Fatalf("PushVersion with failing compaction: %v", err)
		}
		versions, err := store.ListProductVersions(ctx, "demo")
		if err != nil || len(versions) != 2 {
			t.Fatalf("versions after non-fatal compaction = %+v, %v", versions, err)
		}
	})
}

func TestCompactFailurePaths(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("index read error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		fault.readFileHook = func(path string) error {
			if strings.HasSuffix(path, "/_index") {
				return errors.New("index read failed")
			}
			return nil
		}
		if err := store.Compact(ctx, "demo"); err == nil {
			t.Fatal("Compact succeeded despite an index read error")
		}
	})

	t.Run("collect files error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		seedIndex(t, fault.memStore, "demo", &VersionIndex{
			Product: "demo",
			Versions: []VersionRecord{
				{SHA: "new", Tier: TierHot},
				{SHA: "old", Tier: TierHot},
			},
			Archives: map[string]ArchiveRecord{},
		})
		fault.listDirHook = func(dir string) error {
			if strings.HasSuffix(dir, "/old") {
				return errors.New("list failed")
			}
			return nil
		}
		if err := store.Compact(ctx, "demo"); err == nil {
			t.Fatal("Compact succeeded despite a ListDir error")
		}
	})

	t.Run("build archive error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		if _, err := fault.memStore.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
			{LogicalPath: "/cfg/demo/old/a.conf", Content: []byte("x")},
		}}); err != nil {
			t.Fatal(err)
		}
		seedIndex(t, fault.memStore, "demo", &VersionIndex{
			Product: "demo",
			Versions: []VersionRecord{
				{SHA: "new", Tier: TierHot},
				{SHA: "old", Tier: TierHot},
			},
			Archives: map[string]ArchiveRecord{},
		})
		notADir := t.TempDir() + "/file"
		if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		store.archiver.config.ArchiveDir = notADir
		if err := store.Compact(ctx, "demo"); err == nil {
			t.Fatal("Compact succeeded despite a buildArchive error")
		}
	})

	t.Run("index save conflict exhaustion", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		if _, err := fault.memStore.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
			{LogicalPath: "/cfg/demo/old/a.conf", Content: []byte("x")},
		}}); err != nil {
			t.Fatal(err)
		}
		seedIndex(t, fault.memStore, "demo", &VersionIndex{
			Product: "demo",
			Versions: []VersionRecord{
				{SHA: "new", Tier: TierHot},
				{SHA: "old", Tier: TierHot},
			},
			Archives: map[string]ArchiveRecord{},
		})
		fault.upsertHook = func(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			if isIndexBatch(batch) {
				return kvsapi.BatchRevision{}, kvsapi.ErrConflict
			}
			return fault.memStore.UpsertFiles(ctx, batch)
		}
		if err := store.Compact(ctx, "demo"); err == nil {
			t.Fatal("Compact succeeded despite exhausted index CAS retries")
		}
	})

	t.Run("index save non-conflict error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		if _, err := fault.memStore.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
			{LogicalPath: "/cfg/demo/old/a.conf", Content: []byte("x")},
		}}); err != nil {
			t.Fatal(err)
		}
		seedIndex(t, fault.memStore, "demo", &VersionIndex{
			Product: "demo",
			Versions: []VersionRecord{
				{SHA: "new", Tier: TierHot},
				{SHA: "old", Tier: TierHot},
			},
			Archives: map[string]ArchiveRecord{},
		})
		fault.upsertHook = func(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			if isIndexBatch(batch) {
				return kvsapi.BatchRevision{}, errors.New("index write failed")
			}
			return fault.memStore.UpsertFiles(ctx, batch)
		}
		if err := store.Compact(ctx, "demo"); err == nil {
			t.Fatal("Compact succeeded despite an index write error")
		}
	})

	t.Run("empty version content is skipped on delete", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		// The oldest version contains only a nested directory, so
		// collectVersionFiles yields no files and deleteVersionContent is a no-op.
		if _, err := fault.memStore.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
			{LogicalPath: "/cfg/demo/old/deep/file.conf", Content: []byte("x")},
			{LogicalPath: "/cfg/demo/new/a.conf", Content: []byte("y")},
		}}); err != nil {
			t.Fatal(err)
		}
		seedIndex(t, fault.memStore, "demo", &VersionIndex{
			Product: "demo",
			Versions: []VersionRecord{
				{SHA: "new", Tier: TierHot},
				{SHA: "old", Tier: TierHot},
			},
			Archives: map[string]ArchiveRecord{},
		})
		if err := store.Compact(ctx, "demo"); err != nil {
			t.Fatalf("Compact: %v", err)
		}
		versions, err := store.ListProductVersions(ctx, "demo")
		if err != nil {
			t.Fatal(err)
		}
		if v := versions[len(versions)-1]; v.Tier != TierCold {
			t.Fatalf("old version tier = %q, want cold", v.Tier)
		}
	})

	t.Run("collect file read error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		if _, err := fault.memStore.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
			{LogicalPath: "/cfg/demo/old/a.conf", Content: []byte("x")},
			{LogicalPath: "/cfg/demo/new/a.conf", Content: []byte("y")},
		}}); err != nil {
			t.Fatal(err)
		}
		seedIndex(t, fault.memStore, "demo", &VersionIndex{
			Product: "demo",
			Versions: []VersionRecord{
				{SHA: "new", Tier: TierHot},
				{SHA: "old", Tier: TierHot},
			},
			Archives: map[string]ArchiveRecord{},
		})
		fault.readFileHook = func(path string) error {
			if path == "/cfg/demo/old/a.conf" {
				return errors.New("read failed")
			}
			return nil
		}
		if err := store.Compact(ctx, "demo"); err == nil {
			t.Fatal("Compact succeeded despite a version file read error")
		}
	})
}

func TestSetCurrentErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, fault := newFaultTestStore(t, 5)
	if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err != nil {
		t.Fatal(err)
	}

	if err := store.SetCurrent(ctx, "demo", ""); err == nil {
		t.Fatal("SetCurrent accepted an empty sha")
	}

	fault.readFileHook = func(path string) error {
		if strings.HasSuffix(path, "/_index") {
			return errors.New("index read failed")
		}
		return nil
	}
	if err := store.SetCurrent(ctx, "demo", "sha1"); err == nil {
		t.Fatal("SetCurrent succeeded despite an index read error")
	}
	fault.readFileHook = nil

	fault.upsertHook = func(context.Context, kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
		return kvsapi.BatchRevision{}, errors.New("write failed")
	}
	if err := store.SetCurrent(ctx, "demo", "sha1"); err == nil {
		t.Fatal("SetCurrent succeeded despite a write error")
	}
}

func TestReadAndStatErrorPaths(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	store, fault := newFaultTestStore(t, 5)
	if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err != nil {
		t.Fatal(err)
	}

	// "current" with no current pointer set.
	if _, err := store.ReadFile(ctx, "/cfg/demo/current/a.conf"); err == nil {
		t.Fatal("ReadFile(current) succeeded without a current pointer")
	}
	if _, err := store.ListDir(ctx, "/cfg/demo/current"); err == nil {
		t.Fatal("ListDir(current) succeeded without a current pointer")
	}
	if _, err := store.Stat(ctx, "/cfg/demo/current/a.conf"); err == nil {
		t.Fatal("Stat(current/file) succeeded without a current pointer")
	}

	// Non-NotExist read error from the hot tier.
	fault.readFileHook = func(path string) error {
		if path == "/cfg/demo/sha1/a.conf" {
			return errors.New("read failed")
		}
		return nil
	}
	if _, err := store.ReadFile(ctx, "/cfg/demo/sha1/a.conf"); err == nil {
		t.Fatal("ReadFile succeeded despite a hot-tier read error")
	}
	fault.readFileHook = nil

	// Cold fallback where loading the index itself fails.
	fault.readFileHook = func(path string) error {
		if strings.HasSuffix(path, "/_index") {
			return errors.New("index read failed")
		}
		return nil
	}
	if _, err := store.ReadFile(ctx, "/cfg/demo/unknown/missing.conf"); err == nil {
		t.Fatal("ReadFile succeeded despite an index read error")
	}
	if _, err := store.ListDir(ctx, "/cfg/demo"); err == nil {
		t.Fatal("ListDir(product) succeeded despite an index read error")
	}
	if _, err := store.ListProductVersions(ctx, "demo"); err == nil {
		t.Fatal("ListProductVersions succeeded despite an index read error")
	}
	fault.readFileHook = nil

	// Non-NotExist stat error from the hot tier.
	fault.statHook = func(path string) error {
		if path == "/cfg/demo/sha1/a.conf" {
			return errors.New("stat failed")
		}
		return nil
	}
	if _, err := store.Stat(ctx, "/cfg/demo/sha1/a.conf"); err == nil {
		t.Fatal("Stat succeeded despite a hot-tier stat error")
	}
	fault.statHook = nil

	// Stat/ListDir for a version with neither hot content nor a manifest.
	if _, err := store.Stat(ctx, "/cfg/demo/unknown/missing.conf"); err == nil {
		t.Fatal("Stat succeeded for a version without a manifest")
	}
	if _, err := store.ListDir(ctx, "/cfg/demo/unknown"); err == nil {
		t.Fatal("ListDir succeeded for a version without a manifest")
	}

	if _, err := store.parsePath("/cfg/demo/_bad/file"); err == nil {
		t.Fatal("parsePath accepted an invalid sha")
	}
}

func TestManifestAndIndexErrorBranches(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("manifest missing", func(t *testing.T) {
		store, _ := newFaultTestStore(t, 1)
		if _, err := store.loadManifest(ctx, "demo", "missing"); err == nil {
			t.Fatal("loadManifest succeeded for a missing manifest")
		}
	})

	t.Run("manifest malformed", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		if _, err := fault.memStore.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
			{LogicalPath: kvsManifestKey("/cfg", "demo", "sha1"), Content: []byte("{not json")},
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.loadManifest(ctx, "demo", "sha1"); err == nil {
			t.Fatal("loadManifest accepted malformed JSON")
		}
	})

	t.Run("load index read error", func(t *testing.T) {
		_, fault := newFaultTestStore(t, 1)
		fault.readFileHook = func(path string) error {
			if strings.HasSuffix(path, "/_index") {
				return errors.New("read failed")
			}
			return nil
		}
		if _, _, err := loadIndex(ctx, fault, "/cfg", "demo"); err == nil {
			t.Fatal("loadIndex succeeded despite a read error")
		}
	})

	t.Run("load index stat error", func(t *testing.T) {
		store, fault := newFaultTestStore(t, 1)
		if err := store.PushVersion(ctx, "demo", "sha1", map[string][]byte{"a.conf": []byte("a")}); err != nil {
			t.Fatal(err)
		}
		fault.statHook = func(path string) error {
			if strings.HasSuffix(path, "/_index") {
				return errors.New("stat failed")
			}
			return nil
		}
		if _, _, err := loadIndex(ctx, fault, "/cfg", "demo"); err == nil {
			t.Fatal("loadIndex succeeded despite a stat error")
		}
	})

	t.Run("save index marshal error", func(t *testing.T) {
		backing := newMemStore()
		idx := &VersionIndex{
			Product: "demo",
			Versions: []VersionRecord{{
				SHA:       "sha1",
				Tier:      TierHot,
				CreatedAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
			}},
		}
		if err := saveIndex(ctx, backing, "/cfg", "demo", idx, ""); err == nil {
			t.Fatal("saveIndex succeeded marshaling an out-of-range timestamp")
		}
	})
}

func TestStatMissingAfterManifestLookup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, fault := newFaultTestStore(t, 1)

	// A manifest exists but does not contain the requested file.
	if _, err := fault.memStore.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
		{LogicalPath: kvsManifestKey("/cfg", "demo", "sha1"), Content: []byte(`[]`)},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Stat(ctx, "/cfg/demo/sha1/missing.conf"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat(missing in manifest) = %v, want fs.ErrNotExist", err)
	}
}

func TestDeleteVersionContentEmptyIsNoOp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, fault := newFaultTestStore(t, 1)

	called := false
	fault.deleteHook = func(context.Context, kvsapi.DeleteBatch) (kvsapi.BatchRevision, error) {
		called = true
		return kvsapi.BatchRevision{}, nil
	}
	store.deleteVersionContent(ctx, "demo", "sha1", map[string][]byte{})
	if called {
		t.Fatal("deleteVersionContent issued a delete for an empty file set")
	}
}
