package cfg

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/radryc/packager/pipeline"
	pkgstorage "github.com/radryc/packager/storage"
)

// fakeS3 is a minimal in-memory S3-compatible object server. It supports the
// PUT/GET/HEAD operations used by the archiver.
type fakeS3 struct {
	mu      sync.Mutex
	bucket  string
	objects map[string][]byte
	failPut bool
}

func newFakeS3(t *testing.T, bucket string) (*fakeS3, *httptest.Server) {
	t.Helper()
	s := &fakeS3{bucket: bucket, objects: make(map[string][]byte)}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return s, srv
}

func (s *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/"+s.bucket+"/")

	switch r.Method {
	case http.MethodPut:
		if s.failPut {
			http.Error(w, "put failed", http.StatusInternalServerError)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		s.mu.Lock()
		s.objects[key] = body
		s.mu.Unlock()
		w.Header().Set("ETag", `"fake"`)
		w.WriteHeader(http.StatusOK)

	case http.MethodHead:
		s.mu.Lock()
		data, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		s.mu.Lock()
		data, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		start, end := 0, len(data)
		if rh := r.Header.Get("Range"); rh != "" {
			spec := strings.TrimPrefix(rh, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			if len(parts) != 2 {
				http.Error(w, "bad range", http.StatusBadRequest)
				return
			}
			start, _ = strconv.Atoi(parts[0])
			if parts[1] != "" {
				end, _ = strconv.Atoi(parts[1])
				end++
			}
			if start < 0 || start >= len(data) {
				http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if end > len(data) {
				end = len(data)
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, len(data)))
			w.WriteHeader(http.StatusPartialContent)
		}
		w.Header().Set("Content-Length", strconv.Itoa(end-start))
		_, _ = w.Write(data[start:end])

	default:
		http.Error(w, "unsupported", http.StatusMethodNotAllowed)
	}
}

func newLocalArchiver(t *testing.T) *Archiver {
	t.Helper()
	key := randomKey(t)
	p, err := pipeline.NewPipeline(key)
	if err != nil {
		t.Fatal(err)
	}
	return &Archiver{
		config: Config{
			ArchiveDir:    t.TempDir(),
			EncryptionKey: key,
			Storage:       StorageConfig{Type: StorageTypeLocal},
		},
		pipeline: p,
	}
}

func newS3Archiver(t *testing.T, endpoint, bucket string) *Archiver {
	t.Helper()
	ctx := context.Background()
	key := randomKey(t)
	p, err := pipeline.NewPipeline(key)
	if err != nil {
		t.Fatal(err)
	}
	storageCfg := StorageConfig{
		Type:              StorageTypeS3,
		S3Region:          "us-east-1",
		S3Bucket:          bucket,
		S3Endpoint:        endpoint,
		S3AccessKeyID:     "test-key",
		S3SecretAccessKey: "test-secret",
		S3UsePathStyle:    true,
	}
	client, err := pkgstorage.NewS3Client(ctx, pkgstorage.S3Config{
		Region:          storageCfg.S3Region,
		Endpoint:        storageCfg.S3Endpoint,
		AccessKeyID:     storageCfg.S3AccessKeyID,
		SecretAccessKey: storageCfg.S3SecretAccessKey,
		UsePathStyle:    storageCfg.S3UsePathStyle,
	})
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}
	return &Archiver{
		config:   Config{ArchiveDir: t.TempDir(), EncryptionKey: key, Storage: storageCfg},
		pipeline: p,
		s3Client: client,
	}
}

func TestObjectKeyHelpers(t *testing.T) {
	t.Parallel()

	cases := []struct {
		prefix string
		want   string
	}{
		{prefix: "", want: "app/id.pack"},
		{prefix: "cfg/archives/", want: "cfg/archives/app/id.pack"},
		{prefix: "cfg/archives", want: "cfg/archives/app/id.pack"},
	}
	for _, tc := range cases {
		a := &Archiver{config: Config{Storage: StorageConfig{S3Prefix: tc.prefix}}}
		if got := a.s3ObjectKey("app", "id"); got != tc.want {
			t.Errorf("s3ObjectKey(prefix=%q) = %q, want %q", tc.prefix, got, tc.want)
		}
		a = &Archiver{config: Config{Storage: StorageConfig{GCSPrefix: tc.prefix}}}
		if got := a.gcsObjectKey("app", "id"); got != tc.want {
			t.Errorf("gcsObjectKey(prefix=%q) = %q, want %q", tc.prefix, got, tc.want)
		}
	}
}

func TestNopReadSeekCloser(t *testing.T) {
	t.Parallel()
	n := &nopReadSeekCloser{r: bytes.NewReader([]byte("abcdef"))}
	buf := make([]byte, 3)
	if _, err := n.Read(buf); err != nil {
		t.Fatalf("Read: %v", err)
	}
	if string(buf) != "abc" {
		t.Fatalf("Read = %q", buf)
	}
	if off, err := n.Seek(1, io.SeekStart); err != nil || off != 1 {
		t.Fatalf("Seek = (%d, %v)", off, err)
	}
	if err := n.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestReadFooterIndexSizeBranches(t *testing.T) {
	t.Parallel()

	short, err := os.CreateTemp(t.TempDir(), "short")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := short.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if _, err := short.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if size, err := readFooterIndexSize(short, 3); err != nil || size != 0 {
		t.Fatalf("readFooterIndexSize(short) = (%d, %v)", size, err)
	}
	_ = short.Close()

	full, err := os.CreateTemp(t.TempDir(), "full")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, 42)
	if _, err := full.Write(buf); err != nil {
		t.Fatal(err)
	}
	info, err := full.Stat()
	if err != nil {
		t.Fatal(err)
	}
	_ = full.Close()
	if _, err := readFooterIndexSize(full, info.Size()); err == nil {
		t.Fatal("readFooterIndexSize succeeded on a closed file")
	}
}

func TestBuildArchiveLocalErrorBranches(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("mkdir failure", func(t *testing.T) {
		a := newLocalArchiver(t)
		notADir := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		a.config.ArchiveDir = notADir
		if _, err := a.buildArchive(ctx, "app", []string{"sha1"}, map[string]map[string][]byte{
			"sha1": {"a.conf": []byte("a")},
		}); err == nil {
			t.Fatal("buildArchive succeeded with an invalid ArchiveDir")
		}
	})

	t.Run("create failure", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root; directory permissions are not enforced")
		}
		a := newLocalArchiver(t)
		productDir := filepath.Join(a.config.ArchiveDir, "app")
		if err := os.MkdirAll(productDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(productDir, 0o755) })
		if _, err := a.buildArchive(ctx, "app", []string{"sha1"}, map[string]map[string][]byte{
			"sha1": {"a.conf": []byte("a")},
		}); err == nil {
			t.Fatal("buildArchive succeeded with an unwritable product directory")
		}
	})
}

func TestS3BuildOpenAndRead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	const bucket = "cfg-bucket"
	objects, srv := newFakeS3(t, bucket)
	a := newS3Archiver(t, srv.URL, bucket)
	a.config.Storage.S3Prefix = "archives"

	files := map[string]map[string][]byte{
		"sha1": {"app.conf": []byte("listen 80")},
	}
	rec, err := a.buildArchive(ctx, "app", []string{"sha1"}, files)
	if err != nil {
		t.Fatalf("buildArchive: %v", err)
	}
	wantKey := "archives/app/" + rec.ID + ".pack"
	if rec.Path != wantKey {
		t.Fatalf("rec.Path = %q, want %q", rec.Path, wantKey)
	}
	objects.mu.Lock()
	stored, ok := objects.objects[wantKey]
	objects.mu.Unlock()
	if !ok || len(stored) == 0 {
		t.Fatalf("archive was not uploaded to the fake S3 server (present=%v size=%d)", ok, len(stored))
	}

	data, err := a.readFile(ctx, rec, "sha1", "app.conf")
	if err != nil {
		t.Fatalf("readFile from S3 archive: %v", err)
	}
	if string(data) != "listen 80" {
		t.Fatalf("readFile = %q", data)
	}
}

func TestS3UploadFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	const bucket = "cfg-bucket"
	objects, srv := newFakeS3(t, bucket)
	objects.failPut = true
	a := newS3Archiver(t, srv.URL, bucket)

	if _, err := a.buildArchive(ctx, "app", []string{"sha1"}, map[string]map[string][]byte{
		"sha1": {"a.conf": []byte("a")},
	}); err == nil {
		t.Fatal("buildArchive succeeded despite an S3 upload failure")
	}
}

func TestUploadToS3OpenError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const bucket = "cfg-bucket"
	_, srv := newFakeS3(t, bucket)
	a := newS3Archiver(t, srv.URL, bucket)

	if err := a.uploadToS3(ctx, filepath.Join(t.TempDir(), "missing"), "key"); err == nil {
		t.Fatal("uploadToS3 succeeded for a missing local file")
	}
}

func TestNewArchiverStorageBranches(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key := randomKey(t)

	const bucket = "cfg-bucket"
	_, srv := newFakeS3(t, bucket)

	valid, err := newArchiver(ctx, Config{
		EncryptionKey: key,
		Storage: StorageConfig{
			Type:              StorageTypeS3,
			S3Region:          "us-east-1",
			S3Bucket:          bucket,
			S3Endpoint:        srv.URL,
			S3AccessKeyID:     "key",
			S3SecretAccessKey: "secret",
			S3UsePathStyle:    true,
		},
	})
	if err != nil {
		t.Fatalf("newArchiver(S3): %v", err)
	}
	if valid.s3Client == nil {
		t.Fatal("newArchiver(S3) did not create an S3 client")
	}

	if _, err := newArchiver(ctx, Config{
		EncryptionKey: key,
		Storage:       StorageConfig{Type: StorageTypeS3, S3Bucket: bucket},
	}); err == nil {
		t.Fatal("newArchiver(S3) accepted a config without a region")
	}

	if _, err := newArchiver(ctx, Config{
		EncryptionKey: key,
		Storage: StorageConfig{
			Type:               StorageTypeGCS,
			GCSBucket:          bucket,
			GCSCredentialsJSON: []byte("not-json"),
		},
	}); err == nil {
		t.Fatal("newArchiver(GCS) accepted malformed credentials")
	}
}

func TestOpenArchiveLocalFallback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	a := newLocalArchiver(t)
	rec, err := a.buildArchive(ctx, "app", []string{"sha1"}, map[string]map[string][]byte{
		"sha1": {"a.conf": []byte("x")},
	})
	if err != nil {
		t.Fatalf("buildArchive: %v", err)
	}

	// Move the archive and make rec.Path relative to ArchiveDir so the first
	// open attempt fails and the fallback path is used.
	moved := "moved.pack"
	if err := os.Rename(rec.Path, filepath.Join(a.config.ArchiveDir, moved)); err != nil {
		t.Fatal(err)
	}
	rec.Path = moved
	ar, err := a.openArchive(ctx, rec)
	if err != nil {
		t.Fatalf("openArchive fallback: %v", err)
	}
	_ = ar.Close()
}

func TestOpenArchiveErrorBranches(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a := newLocalArchiver(t)

	if _, err := a.openArchive(ctx, ArchiveRecord{Path: filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Fatal("openArchive succeeded for a missing archive")
	}

	garbage := filepath.Join(t.TempDir(), "garbage.pack")
	if err := os.WriteFile(garbage, bytes.Repeat([]byte("x"), 64), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.openArchive(ctx, ArchiveRecord{Path: garbage}); err == nil {
		t.Fatal("openArchive succeeded for a malformed archive")
	}
}

func TestReadFileMissingArchiveEntry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	a := newLocalArchiver(t)
	rec, err := a.buildArchive(ctx, "app", []string{"sha1"}, map[string]map[string][]byte{
		"sha1": {"a.conf": []byte("x")},
	})
	if err != nil {
		t.Fatalf("buildArchive: %v", err)
	}
	if _, err := a.readFile(ctx, rec, "sha1", "missing.conf"); err == nil {
		t.Fatal("readFile succeeded for a missing archive entry")
	}
}

func TestReadFileMissingArchive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a := newLocalArchiver(t)
	if _, err := a.readFile(ctx, ArchiveRecord{Path: filepath.Join(t.TempDir(), "missing")}, "sha1", "a.conf"); err == nil {
		t.Fatal("readFile succeeded for a missing archive")
	}
}

func TestOpenArchiveS3ClientError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const bucket = "cfg-bucket"
	_, srv := newFakeS3(t, bucket)
	a := newS3Archiver(t, srv.URL, bucket)
	a.config.Storage.S3Region = "" // NewS3Client rejects a missing region.
	if _, err := a.openArchive(ctx, ArchiveRecord{Path: "app/archive.pack"}); err == nil {
		t.Fatal("openArchive succeeded without an S3 region")
	}
}

func TestUploadToGCSOpenError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a := newLocalArchiver(t)
	if err := a.uploadToGCS(ctx, filepath.Join(t.TempDir(), "missing"), "key"); err == nil {
		t.Fatal("uploadToGCS succeeded for a missing local file")
	}
}
