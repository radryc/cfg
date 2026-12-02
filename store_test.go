package cfg

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/radryc/kvs/pkg/kvsapi"
)

// memStore is an in-memory kvsapi.Store used to exercise the cfg store without
// a real pebble/raft backend.
type memStore struct {
	mu    sync.Mutex
	files map[string]memEntry
	seq   int
}

type memEntry struct {
	content []byte
	version string
	modTime time.Time
}

func newMemStore() *memStore {
	return &memStore{files: make(map[string]memEntry)}
}

func (m *memStore) ReadFile(_ context.Context, logicalPath string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.files[logicalPath]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return append([]byte(nil), entry.content...), nil
}

func (m *memStore) ListDir(_ context.Context, logicalDir string) ([]kvsapi.DirEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	prefix := strings.TrimSuffix(logicalDir, "/") + "/"
	children := make(map[string]kvsapi.DirEntry)
	found := false
	for logicalPath, entry := range m.files {
		if !strings.HasPrefix(logicalPath, prefix) {
			continue
		}
		rest := strings.TrimPrefix(logicalPath, prefix)
		if rest == "" {
			continue
		}
		found = true
		if idx := strings.Index(rest, "/"); idx >= 0 {
			name := rest[:idx]
			children[name] = kvsapi.DirEntry{Name: name, IsDir: true}
		} else {
			children[rest] = kvsapi.DirEntry{Name: rest, Size: int64(len(entry.content))}
		}
	}
	if !found {
		return nil, fs.ErrNotExist
	}
	out := make([]kvsapi.DirEntry, 0, len(children))
	for _, entry := range children {
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (m *memStore) Stat(_ context.Context, logicalPath string) (kvsapi.FileInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.files[logicalPath]
	if !ok {
		return kvsapi.FileInfo{}, fs.ErrNotExist
	}
	return kvsapi.FileInfo{
		Path:      logicalPath,
		Size:      int64(len(entry.content)),
		VersionID: entry.version,
		ModTime:   entry.modTime,
	}, nil
}

func (m *memStore) Watch(context.Context, []string) (<-chan kvsapi.ChangeEvent, error) {
	return make(chan kvsapi.ChangeEvent), nil
}

func (m *memStore) UpsertFiles(_ context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, write := range batch.Writes {
		current, exists := m.files[write.LogicalPath]
		switch write.ExpectedVersionID {
		case "":
			// Unconditional write.
		case kvsapi.ExpectedVersionAbsent:
			if exists {
				return kvsapi.BatchRevision{}, kvsapi.ErrConflict
			}
		default:
			if !exists || current.version != write.ExpectedVersionID {
				return kvsapi.BatchRevision{}, kvsapi.ErrConflict
			}
		}
	}

	revision := kvsapi.BatchRevision{BatchRevisionID: fmt.Sprintf("batch-%d", m.seq)}
	for _, write := range batch.Writes {
		m.seq++
		version := fmt.Sprintf("v%d", m.seq)
		m.files[write.LogicalPath] = memEntry{
			content: append([]byte(nil), write.Content...),
			version: version,
			modTime: time.Now().UTC(),
		}
		revision.Files = append(revision.Files, kvsapi.FileVersion{
			LogicalPath:     write.LogicalPath,
			VersionID:       version,
			BatchRevisionID: revision.BatchRevisionID,
		})
	}
	return revision, nil
}

func (m *memStore) DeletePaths(_ context.Context, batch kvsapi.DeleteBatch) (kvsapi.BatchRevision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, del := range batch.Deletes {
		current, exists := m.files[del.LogicalPath]
		if del.ExpectedVersionID != "" && (!exists || current.version != del.ExpectedVersionID) {
			return kvsapi.BatchRevision{}, kvsapi.ErrConflict
		}
	}
	for _, del := range batch.Deletes {
		delete(m.files, del.LogicalPath)
	}
	return kvsapi.BatchRevision{BatchRevisionID: "delete"}, nil
}

func (m *memStore) ListVersions(context.Context, string) ([]kvsapi.FileVersion, error) {
	return nil, nil
}

func (m *memStore) GetVersion(context.Context, string, string) (kvsapi.VersionedFile, error) {
	return kvsapi.VersionedFile{}, fs.ErrNotExist
}

func newTestStore(t *testing.T, maxHot int) (*CfgStore, *memStore) {
	t.Helper()
	backing := newMemStore()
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

func TestConfigHelpers(t *testing.T) {
	t.Parallel()

	empty := Config{}
	if got := empty.maxHotVersions(); got != 5 {
		t.Fatalf("default maxHotVersions = %d, want 5", got)
	}
	if got := empty.rootPrefix(); got != "/cfg" {
		t.Fatalf("default rootPrefix = %q, want /cfg", got)
	}

	configured := Config{MaxHotVersions: 2, RootPrefix: "/custom/root/"}
	if got := configured.maxHotVersions(); got != 2 {
		t.Fatalf("maxHotVersions = %d, want 2", got)
	}
	if got := configured.rootPrefix(); got != "/custom/root" {
		t.Fatalf("rootPrefix = %q, want /custom/root", got)
	}
}

func TestValidationHelpers(t *testing.T) {
	t.Parallel()

	productCases := []struct {
		in      string
		wantErr bool
	}{
		{"", true},
		{"my-app", false},
		{"a/b", true},
		{"a\x00b", true},
		{"_hidden", true},
		{".hidden", true},
		{"manifests", true},
		{"_index", true},
	}
	for _, tc := range productCases {
		if err := validateProduct(tc.in); (err != nil) != tc.wantErr {
			t.Errorf("validateProduct(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
		}
	}

	shaCases := []struct {
		in      string
		wantErr bool
	}{
		{"", true},
		{"current", true},
		{"a/b", true},
		{"a\x00b", true},
		{"_hidden", true},
		{".hidden", true},
		{"deadbeef", false},
	}
	for _, tc := range shaCases {
		if err := validateSHA(tc.in); (err != nil) != tc.wantErr {
			t.Errorf("validateSHA(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
		}
	}

	pathCases := []struct {
		in      string
		wantErr bool
	}{
		{"", true},
		{"/absolute", true},
		{"a/../b", true},
		{"a//b", true},
		{"app.conf", false},
		{"nested/app.conf", false},
	}
	for _, tc := range pathCases {
		if err := validateFilePath(tc.in); (err != nil) != tc.wantErr {
			t.Errorf("validateFilePath(%q) error = %v, wantErr %v", tc.in, err, tc.wantErr)
		}
	}
}

func TestKeyHelpers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		got  string
		want string
	}{
		{"index", kvsIndexKey("/cfg", "app"), "/cfg/app/_index"},
		{"current", kvsCurrentKey("/cfg", "app"), "/cfg/app/current"},
		{"manifest", kvsManifestKey("/cfg", "app", "sha1"), "/cfg/app/manifests/sha1"},
		{"version dir", kvsVersionDir("/cfg", "app", "sha1"), "/cfg/app/sha1"},
		{"version file", kvsVersionFileKey("/cfg", "app", "sha1", "a/b.conf"), "/cfg/app/sha1/a/b.conf"},
		{"product dir", kvsProductDir("/cfg", "app"), "/cfg/app"},
		{"archive entry", archiveEntryPath("sha1", "a/b.conf"), "sha1/a/b.conf"},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("%s = %q, want %q", tt.name, tt.got, tt.want)
		}
	}

	for _, name := range []string{"_index", "manifests", "current"} {
		if !isMetaName(name) {
			t.Errorf("isMetaName(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"app.conf", "sha1", ""} {
		if isMetaName(name) {
			t.Errorf("isMetaName(%q) = true, want false", name)
		}
	}
}

func TestVersionIndexHelpers(t *testing.T) {
	t.Parallel()

	idx := &VersionIndex{
		Product: "app",
		Versions: []VersionRecord{
			{SHA: "new", Tier: TierHot},
			{SHA: "old", Tier: TierCold, ArchiveID: "a1"},
		},
		Archives: map[string]ArchiveRecord{"a1": {ID: "a1"}},
	}

	hot := idx.hotVersions()
	if len(hot) != 1 || hot[0].SHA != "new" {
		t.Fatalf("hotVersions = %+v, want only new", hot)
	}
	if v := idx.findVersion("old"); v == nil || v.SHA != "old" {
		t.Fatalf("findVersion(old) = %+v", v)
	}
	if v := idx.findVersion("missing"); v != nil {
		t.Fatalf("findVersion(missing) = %+v, want nil", v)
	}

	idx.markCold("new", "a2")
	if idx.Versions[0].Tier != TierCold || idx.Versions[0].ArchiveID != "a2" {
		t.Fatalf("markCold did not update version: %+v", idx.Versions[0])
	}
	idx.markCold("missing", "a3") // must not panic or mutate.
	if len(idx.Versions) != 2 {
		t.Fatalf("markCold changed version count: %d", len(idx.Versions))
	}
}

func TestLoadAndSaveIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	backing := newMemStore()

	idx, versionID, err := loadIndex(ctx, backing, "/cfg", "app")
	if err != nil {
		t.Fatalf("loadIndex on missing: %v", err)
	}
	if versionID != "" {
		t.Fatalf("expected empty version id for missing index, got %q", versionID)
	}
	if idx.Product != "app" || idx.Versions != nil || idx.Archives == nil {
		t.Fatalf("unexpected default index: %+v", idx)
	}

	idx.Versions = append(idx.Versions, VersionRecord{SHA: "sha1", Tier: TierHot})
	if err := saveIndex(ctx, backing, "/cfg", "app", idx, versionID); err != nil {
		t.Fatalf("saveIndex: %v", err)
	}

	loaded, loadedVersion, err := loadIndex(ctx, backing, "/cfg", "app")
	if err != nil {
		t.Fatalf("loadIndex: %v", err)
	}
	if loadedVersion == "" {
		t.Fatal("expected non-empty version id after save")
	}
	if len(loaded.Versions) != 1 || loaded.Versions[0].SHA != "sha1" {
		t.Fatalf("unexpected loaded index: %+v", loaded)
	}

	// A stale CAS token must be rejected.
	if err := saveIndex(ctx, backing, "/cfg", "app", idx, "stale"); !errors.Is(err, kvsapi.ErrConflict) {
		t.Fatalf("saveIndex with stale version = %v, want ErrConflict", err)
	}

	// Malformed JSON is reported.
	if _, err := backing.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
		{LogicalPath: kvsIndexKey("/cfg", "broken"), Content: []byte("{not json")},
	}}); err != nil {
		t.Fatalf("seed malformed index: %v", err)
	}
	if _, _, err := loadIndex(ctx, backing, "/cfg", "broken"); err == nil {
		t.Fatal("loadIndex accepted malformed JSON")
	}
}

func TestNewValidatesDependencies(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	if _, err := New(ctx, nil, Config{EncryptionKey: randomKey(t)}); err == nil {
		t.Fatal("New accepted a nil KVS store")
	}
	if _, err := New(ctx, newMemStore(), Config{}); err == nil {
		t.Fatal("New accepted a missing encryption key")
	}
	if _, err := New(ctx, newMemStore(), Config{
		EncryptionKey: randomKey(t),
		Storage:       StorageConfig{Type: StorageTypeS3},
	}); err == nil {
		t.Fatal("New accepted an S3 backend without a bucket")
	}
	if _, err := New(ctx, newMemStore(), Config{
		EncryptionKey: randomKey(t),
		Storage:       StorageConfig{Type: StorageTypeGCS},
	}); err == nil {
		t.Fatal("New accepted a GCS backend without a bucket")
	}
}

func TestPushVersionAndReadPaths(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t, 3)

	files := map[string][]byte{
		"app.conf":  []byte("listen 80"),
		"extra.txt": []byte("extra"),
	}
	if err := store.PushVersion(ctx, "demo", "sha1", files); err != nil {
		t.Fatalf("PushVersion: %v", err)
	}

	if _, err := store.GetCurrent(ctx, "demo"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("GetCurrent before SetCurrent = %v, want fs.ErrNotExist", err)
	}
	if err := store.SetCurrent(ctx, "demo", "sha1"); err != nil {
		t.Fatalf("SetCurrent: %v", err)
	}
	current, err := store.GetCurrent(ctx, "demo")
	if err != nil || current != "sha1" {
		t.Fatalf("GetCurrent = (%q, %v), want sha1", current, err)
	}
	if err := store.SetCurrent(ctx, "demo", "does-not-exist"); err == nil {
		t.Fatal("SetCurrent accepted an unknown version")
	}

	for _, logicalPath := range []string{"/cfg/demo/sha1/app.conf", "/cfg/demo/current/app.conf"} {
		data, err := store.ReadFile(ctx, logicalPath)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", logicalPath, err)
		}
		if string(data) != "listen 80" {
			t.Fatalf("ReadFile(%s) = %q", logicalPath, data)
		}
	}

	if _, err := store.ReadFile(ctx, "/cfg/demo/sha1"); err == nil {
		t.Fatal("ReadFile on a version directory should fail")
	}
	if _, err := store.ReadFile(ctx, "/cfg/demo/sha1/missing.conf"); err == nil {
		t.Fatal("ReadFile(missing) should fail")
	}

	productEntries, err := store.ListDir(ctx, "/cfg/demo")
	if err != nil {
		t.Fatalf("ListDir(product): %v", err)
	}
	assertEntryNames(t, productEntries, "current", "sha1")

	versionEntries, err := store.ListDir(ctx, "/cfg/demo/sha1")
	if err != nil {
		t.Fatalf("ListDir(version): %v", err)
	}
	assertEntryNames(t, versionEntries, "app.conf", "extra.txt")

	currentEntries, err := store.ListDir(ctx, "/cfg/demo/current")
	if err != nil {
		t.Fatalf("ListDir(current): %v", err)
	}
	assertEntryNames(t, currentEntries, "app.conf", "extra.txt")

	rootInfo, err := store.Stat(ctx, "/cfg/demo")
	if err != nil || rootInfo.Path != "/cfg/demo" {
		t.Fatalf("Stat(product) = (%+v, %v)", rootInfo, err)
	}
	versionInfo, err := store.Stat(ctx, "/cfg/demo/sha1")
	if err != nil || versionInfo.Path != "/cfg/demo/sha1" {
		t.Fatalf("Stat(version dir) = (%+v, %v)", versionInfo, err)
	}
	currentDirInfo, err := store.Stat(ctx, "/cfg/demo/current")
	if err != nil || currentDirInfo.Path != "/cfg/demo/current" {
		t.Fatalf("Stat(current dir) = (%+v, %v)", currentDirInfo, err)
	}
	fileInfo, err := store.Stat(ctx, "/cfg/demo/sha1/app.conf")
	if err != nil {
		t.Fatalf("Stat(file): %v", err)
	}
	if fileInfo.Size != int64(len("listen 80")) {
		t.Fatalf("Stat(file).Size = %d", fileInfo.Size)
	}
	if _, err := store.Stat(ctx, "/cfg/demo/current/app.conf"); err != nil {
		t.Fatalf("Stat(current/file): %v", err)
	}
	if _, err := store.Stat(ctx, "/cfg/demo/sha1/missing.conf"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat(missing file) = %v, want fs.ErrNotExist", err)
	}

	versions, err := store.ListProductVersions(ctx, "demo")
	if err != nil {
		t.Fatalf("ListProductVersions: %v", err)
	}
	if len(versions) != 1 || versions[0].SHA != "sha1" || versions[0].Tier != TierHot {
		t.Fatalf("unexpected versions: %+v", versions)
	}

	// Re-pushing an existing SHA is idempotent.
	if err := store.PushVersion(ctx, "demo", "sha1", files); err != nil {
		t.Fatalf("idempotent PushVersion: %v", err)
	}
	versions, err = store.ListProductVersions(ctx, "demo")
	if err != nil || len(versions) != 1 {
		t.Fatalf("versions after idempotent push = %+v, err %v", versions, err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestPushVersionRejectsUnsafeInput(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t, 3)

	tests := []struct {
		name    string
		product string
		sha     string
		files   map[string][]byte
	}{
		{name: "bad product", product: "_demo", sha: "sha1", files: map[string][]byte{"a": nil}},
		{name: "bad sha", product: "demo", sha: "current", files: map[string][]byte{"a": nil}},
		{name: "absolute file", product: "demo", sha: "sha1", files: map[string][]byte{"/etc/passwd": nil}},
		{name: "traversal file", product: "demo", sha: "sha1", files: map[string][]byte{"../escape": nil}},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			if err := store.PushVersion(ctx, tt.product, tt.sha, tt.files); err == nil {
				t.Fatal("PushVersion accepted unsafe input")
			}
		})
	}

	if versions, err := store.ListProductVersions(ctx, "demo"); err != nil || len(versions) != 0 {
		t.Fatalf("unsafe pushes mutated the index: %+v, %v", versions, err)
	}
}

func TestCompactEvictsColdTier(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t, 1)

	for _, sha := range []string{"sha1", "sha2", "sha3"} {
		if err := store.PushVersion(ctx, "demo", sha, map[string][]byte{"a.conf": []byte(sha)}); err != nil {
			t.Fatalf("PushVersion(%s): %v", sha, err)
		}
	}

	versions, err := store.ListProductVersions(ctx, "demo")
	if err != nil {
		t.Fatalf("ListProductVersions: %v", err)
	}
	if len(versions) != 3 {
		t.Fatalf("expected 3 versions, got %d", len(versions))
	}
	tiers := map[string]string{}
	for _, v := range versions {
		tiers[v.SHA] = v.Tier
	}
	if tiers["sha1"] != TierCold || tiers["sha2"] != TierCold || tiers["sha3"] != TierHot {
		t.Fatalf("unexpected tiers after compaction: %+v", tiers)
	}

	// Cold reads fall back to the packager archive.
	for _, sha := range []string{"sha1", "sha2"} {
		data, err := store.ReadFile(ctx, "/cfg/demo/"+sha+"/a.conf")
		if err != nil {
			t.Fatalf("cold ReadFile(%s): %v", sha, err)
		}
		if string(data) != sha {
			t.Fatalf("cold ReadFile(%s) = %q", sha, data)
		}
	}

	if err := store.SetCurrent(ctx, "demo", "sha1"); err != nil {
		t.Fatalf("SetCurrent(cold): %v", err)
	}
	data, err := store.ReadFile(ctx, "/cfg/demo/current/a.conf")
	if err != nil || string(data) != "sha1" {
		t.Fatalf("ReadFile(current/cold) = (%q, %v)", data, err)
	}

	// Cold directory listing and stat come from the retained manifest.
	entries, err := store.ListDir(ctx, "/cfg/demo/sha1")
	if err != nil {
		t.Fatalf("ListDir(cold): %v", err)
	}
	assertEntryNames(t, entries, "a.conf")
	info, err := store.Stat(ctx, "/cfg/demo/sha1/a.conf")
	if err != nil {
		t.Fatalf("Stat(cold file): %v", err)
	}
	if info.Size != int64(len("sha1")) {
		t.Fatalf("Stat(cold file).Size = %d", info.Size)
	}

	// Compaction is a no-op once the hot tier is within bounds.
	if err := store.Compact(ctx, "demo"); err != nil {
		t.Fatalf("Compact no-op: %v", err)
	}
}

func TestParsePath(t *testing.T) {
	t.Parallel()
	store, _ := newTestStore(t, 1)

	tests := []struct {
		in      string
		want    cfgPath
		wantErr bool
	}{
		{in: "/cfg/demo", want: cfgPath{product: "demo"}},
		{in: "/cfg/demo/sha1", want: cfgPath{product: "demo", sha: "sha1"}},
		{in: "/cfg/demo/current/app.conf", want: cfgPath{product: "demo", sha: "current", filePath: "app.conf"}},
		{in: "/cfg/demo/sha1/nested/app.conf", want: cfgPath{product: "demo", sha: "sha1", filePath: "nested/app.conf"}},
		{in: "/cfg", wantErr: true},
		{in: "/cfg/_demo", wantErr: true},
		{in: "/cfg/demo/current", want: cfgPath{product: "demo", sha: "current"}},
		{in: "/cfg/demo/sha1/../escape", wantErr: true},
	}
	for _, tt := range tests {
		got, err := store.parsePath(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("parsePath(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			continue
		}
		if !tt.wantErr && got != tt.want {
			t.Errorf("parsePath(%q) = %+v, want %+v", tt.in, got, tt.want)
		}
	}

	if _, err := store.ReadFile(context.Background(), "/cfg"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadFile(root) = %v", err)
	}
	if _, err := store.ListDir(context.Background(), "/cfg"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ListDir(root) = %v", err)
	}
	if _, err := store.Stat(context.Background(), "/cfg"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat(root) = %v", err)
	}
}

func TestWatchAndWritePassthrough(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t, 2)

	changes, err := store.Watch(ctx, []string{"/cfg/demo"})
	if err != nil || changes == nil {
		t.Fatalf("Watch = (%v, %v)", changes, err)
	}

	batch, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{Writes: []kvsapi.PathWrite{
		{LogicalPath: "/cfg/demo/sha1/direct.conf", Content: []byte("direct")},
	}})
	if err != nil {
		t.Fatalf("UpsertFiles passthrough: %v", err)
	}
	if len(batch.Files) != 1 {
		t.Fatalf("UpsertFiles returned %d files", len(batch.Files))
	}
	data, err := store.ReadFile(ctx, "/cfg/demo/sha1/direct.conf")
	if err != nil || string(data) != "direct" {
		t.Fatalf("ReadFile(direct) = (%q, %v)", data, err)
	}

	if _, err := store.DeletePaths(ctx, kvsapi.DeleteBatch{Deletes: []kvsapi.PathDelete{
		{LogicalPath: "/cfg/demo/sha1/direct.conf"},
	}}); err != nil {
		t.Fatalf("DeletePaths passthrough: %v", err)
	}
	if _, err := store.ReadFile(ctx, "/cfg/demo/sha1/direct.conf"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadFile after delete = %v", err)
	}

	if versions, err := store.ListVersions(ctx, "/cfg/demo/sha1/direct.conf"); err != nil || versions != nil {
		t.Fatalf("ListVersions passthrough = (%v, %v)", versions, err)
	}
	if _, err := store.GetVersion(ctx, "/cfg/demo/sha1/direct.conf", "v1"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("GetVersion passthrough = %v", err)
	}
}

func TestInvalidProductReadsAndLists(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t, 1)

	if _, err := store.GetCurrent(ctx, "_bad"); err == nil {
		t.Fatal("GetCurrent accepted an invalid product")
	}
	if _, err := store.ListProductVersions(ctx, "_bad"); err == nil {
		t.Fatal("ListProductVersions accepted an invalid product")
	}
	if err := store.SetCurrent(ctx, "_bad", "sha1"); err == nil {
		t.Fatal("SetCurrent accepted an invalid product")
	}
	if err := store.Compact(ctx, "_bad"); err == nil {
		t.Fatal("Compact accepted an invalid product")
	}
}

func TestReadColdFileErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, backing := newTestStore(t, 1)

	// A version that exists in the index but is hot while KVS has no file.
	idx := defaultIndex("demo")
	idx.Versions = []VersionRecord{{SHA: "sha1", Tier: TierHot}}
	if err := saveIndex(ctx, backing, "/cfg", "demo", idx, ""); err != nil {
		t.Fatalf("saveIndex: %v", err)
	}
	if _, err := store.ReadFile(ctx, "/cfg/demo/sha1/missing"); err == nil {
		t.Fatal("expected an error reading a hot version with a missing file")
	}

	// Unknown version.
	if _, err := store.ReadFile(ctx, "/cfg/demo/unknown/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadFile(unknown version) = %v", err)
	}

	// Cold version pointing at a missing archive.
	idx.Versions = append(idx.Versions, VersionRecord{SHA: "cold", Tier: TierCold, ArchiveID: "nope"})
	if err := saveIndex(ctx, backing, "/cfg", "demo", idx, ""); err != nil {
		t.Fatalf("saveIndex cold: %v", err)
	}
	if _, err := store.ReadFile(ctx, "/cfg/demo/cold/missing"); err == nil {
		t.Fatal("expected an error for a cold version with a missing archive")
	}
}

func assertEntryNames(t *testing.T, entries []kvsapi.DirEntry, want ...string) {
	t.Helper()
	got := make([]string, len(entries))
	for i, entry := range entries {
		got[i] = entry.Name
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("entry names = %v, want %v", got, want)
	}
}
