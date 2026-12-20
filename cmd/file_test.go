package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
	"github.com/zzenonn/zstore/internal/service"
)

// captureStderr redirects os.Stderr for the duration of fn, returning
// everything written to it - for checking that the progress bar writes
// there (item 9) and that --quiet actually suppresses it.
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	orig := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = orig }()

	fn()

	w.Close()
	var buf bytes.Buffer
	io.Copy(&buf, r)
	return buf.String()
}

// memMetadataRepo is a minimal in-memory service.MetadataRepository, for
// tests in this package that need a working fileService without a real
// DynamoDB table.
type memMetadataRepo struct {
	mu      sync.Mutex
	records map[string]domain.ObjectMetadata
}

func newMemMetadataRepo() *memMetadataRepo {
	return &memMetadataRepo{records: make(map[string]domain.ObjectMetadata)}
}

func metaKey(prefix, fileName string) string { return prefix + "/" + fileName }

func (r *memMetadataRepo) CreateMetadata(_ context.Context, metadata domain.ObjectMetadata) (domain.ObjectMetadata, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records[metaKey(metadata.Prefix, metadata.FileName)] = metadata
	return metadata, nil
}

func (r *memMetadataRepo) GetMetadata(_ context.Context, prefix, fileName string) (domain.ObjectMetadata, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.records[metaKey(prefix, fileName)]
	if !ok {
		return domain.ObjectMetadata{}, fmt.Errorf("%w: %s/%s", zerrors.ErrMetadataNotFound, prefix, fileName)
	}
	return m, nil
}

func (r *memMetadataRepo) ListMetadataByPrefix(_ context.Context, prefix string) ([]domain.ObjectMetadata, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []domain.ObjectMetadata
	for k, m := range r.records {
		if strings.HasPrefix(k, prefix) {
			out = append(out, m)
		}
	}
	return out, nil
}

func (r *memMetadataRepo) DeleteMetadata(_ context.Context, prefix, fileName string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.records, metaKey(prefix, fileName))
	return nil
}

// listPartialFiles returns the names of every "*.partial" entry in dir,
// for asserting that downloadToFile never leaves one behind.
func listPartialFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	var partials []string
	for _, e := range entries {
		if strings.Contains(e.Name(), ".partial") {
			partials = append(partials, e.Name())
		}
	}
	return partials
}

// withTestFileService builds a fileService backed by in-memory stores,
// installs it as the package-level fileService for the duration of the
// test, and restores the previous value on cleanup - downloadToFile and
// the upload/download/delete/list commands all read that package var
// directly rather than taking it as a parameter.
func withTestFileService(t *testing.T) (*service.FileService, map[string]*memstore.Store) {
	t.Helper()
	registry := placement.NewBucketRegistry()
	stores := map[string]*memstore.Store{
		"bucket-a": memstore.New("bucket-a", "s3"),
		"bucket-b": memstore.New("bucket-b", "s3"),
		"bucket-c": memstore.New("bucket-c", "s3"),
	}
	for name, store := range stores {
		if err := registry.RegisterBucket(name, store); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	svc := service.NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	prev := fileService
	fileService = svc
	t.Cleanup(func() { fileService = prev })
	return svc, stores
}

// TestResolveUploadKey covers C4's CLI half: a bare "zs://" (parses to
// an empty key) must be treated the same as a key ending in "/" - both
// store the object under the source file's base name.
func TestResolveUploadKey(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		filePath string
		want     string
	}{
		{"no destination", []string{"src.bin"}, "/tmp/src.bin", "src.bin"},
		{"zs:// (empty key)", []string{"src.bin", "zs://"}, "/tmp/src.bin", "src.bin"},
		{"zs:/// (root, trailing slash)", []string{"src.bin", "zs:///"}, "/tmp/src.bin", "/src.bin"},
		{"trailing slash with prefix", []string{"src.bin", "zs://a/"}, "/tmp/src.bin", "a/src.bin"},
		{"explicit key unchanged", []string{"src.bin", "zs://a/b.bin"}, "/tmp/src.bin", "a/b.bin"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := resolveUploadKey(c.args, c.filePath)
			if err != nil {
				t.Fatalf("resolveUploadKey: %v", err)
			}
			if got != c.want {
				t.Errorf("resolveUploadKey(%v, %q) = %q, want %q", c.args, c.filePath, got, c.want)
			}
		})
	}
}

func TestDownloadToFile_WritesTempNextToOutputAndRenames(t *testing.T) {
	svc, _ := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("hello zstore "), 1000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/partial-download.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	if err := downloadToFile(ctx, key, outputPath, true); err != nil {
		t.Fatalf("downloadToFile: %v", err)
	}

	got, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("ReadFile output: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("downloaded content mismatch")
	}
	if partials := listPartialFiles(t, outDir); len(partials) != 0 {
		t.Errorf("expected no .partial files left behind after success, found: %v", partials)
	}
}

// TestDownloadToFile_NewFileGetsDefaultModeNotCreateTempsMode covers C7:
// os.CreateTemp always creates its file 0600, but a freshly downloaded
// file must end up with the normal umask-reduced default (0666&^umask),
// the same as os.Create would give it.
func TestDownloadToFile_NewFileGetsDefaultModeNotCreateTempsMode(t *testing.T) {
	svc, _ := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("mode "), 1000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/mode-new.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	if err := downloadToFile(ctx, key, outputPath, true); err != nil {
		t.Fatalf("downloadToFile: %v", err)
	}

	info, err := os.Stat(outputPath)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if got, want := info.Mode().Perm(), defaultFileMode().Perm(); got != want {
		t.Errorf("new file mode = %v, want %v (0666 &^ umask)", got, want)
	}
	if got := info.Mode().Perm(); got == 0o600 {
		t.Errorf("new file mode = %v, looks like os.CreateTemp's hardcoded mode leaked through", got)
	}
}

// TestDownloadToFile_OverwriteKeepsExistingFileMode covers C7's other
// half: overwriting a file whose mode differs from the default must
// preserve that mode, since a rename from a different inode (the
// partial file) would otherwise silently replace it.
func TestDownloadToFile_OverwriteKeepsExistingFileMode(t *testing.T) {
	svc, _ := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("mode "), 1000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/mode-overwrite.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	const existingMode = 0o640
	if err := os.WriteFile(outputPath, []byte("old contents"), existingMode); err != nil {
		t.Fatalf("WriteFile (pre-existing output): %v", err)
	}
	if err := os.Chmod(outputPath, existingMode); err != nil {
		t.Fatalf("Chmod: %v", err)
	}

	if err := downloadToFile(ctx, key, outputPath, true); err != nil {
		t.Fatalf("downloadToFile: %v", err)
	}

	info, err := os.Stat(outputPath)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if got, want := info.Mode().Perm(), os.FileMode(existingMode); got != want {
		t.Errorf("overwritten file mode = %v, want %v (the pre-existing file's mode)", got, want)
	}
}

func TestDownloadToFile_RemovesPartialOnFailure(t *testing.T) {
	_, _ = withTestFileService(t)
	ctx := context.Background()

	// No upload at this key - DownloadFile must fail.
	key := "unittest/does-not-exist.bin"
	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")

	if err := downloadToFile(ctx, key, outputPath, true); err == nil {
		t.Fatal("expected an error downloading a key with no metadata")
	}
	if _, err := os.Stat(outputPath); err == nil {
		t.Error("expected outputPath to not exist after a failed download")
	}
	if partials := listPartialFiles(t, outDir); len(partials) != 0 {
		t.Errorf("expected no .partial files left behind after failure, found: %v", partials)
	}
}

func TestDownloadToFile_RejectsNonRegularOutput(t *testing.T) {
	withTestFileService(t)
	ctx := context.Background()

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out-fifo")
	if err := os.Mkdir(outputPath, 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	err := downloadToFile(ctx, "unittest/whatever.bin", outputPath, true)
	if err == nil {
		t.Fatal("expected an error for a non-regular output path")
	}
	if partials := listPartialFiles(t, outDir); len(partials) != 0 {
		t.Errorf("expected no .partial files created for a rejected output path, found: %v", partials)
	}
}

// TestUploadFile_ProgressBar_FinishesOnSuccessExitsOnFailure covers C5/C6
// for the upload path: the bar fills to 100% only when the upload
// actually succeeds, and is exited in place - never showing 100% - on
// any failure.
func TestUploadFile_ProgressBar_FinishesOnSuccessExitsOnFailure(t *testing.T) {
	withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("progress "), 2000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()
	stat, err := src.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	loud := captureStderr(t, func() {
		p := service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}
		if err := uploadFile(ctx, "unittest/progress-upload-success.bin", src, stat.Size(), p, false); err != nil {
			t.Fatalf("uploadFile: %v", err)
		}
	})
	if !strings.Contains(loud, "100%") {
		t.Errorf("expected the upload bar to reach 100%% on success, got: %q", loud)
	}

	if _, err := src.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	failed := captureStderr(t, func() {
		// An invalid shard configuration fails before any shard work
		// starts, but still exercises the same bar lifecycle with a
		// nonzero size, so the bar isn't trivially "finished" at 0/0.
		p := service.UploadParams{DataShards: 0, ParityShards: 2, BlockSize: 16}
		err := uploadFile(ctx, "unittest/progress-upload-fail.bin", src, stat.Size(), p, false)
		if err == nil {
			t.Fatal("expected an error for an invalid shard configuration")
		}
	})
	if strings.Contains(failed, "100%") {
		t.Errorf("expected the upload bar not to reach 100%% on failure, got: %q", failed)
	}
}

// corruptShardWholesale overwrites one shard object of meta with raw[:-1]
// (a truncated object, treated as entirely missing on read), using the
// same round-robin placement UploadFile used to write it.
func corruptShardWholesale(t *testing.T, stores map[string]*memstore.Store, meta domain.ObjectMetadata, shard int) {
	t.Helper()
	seed := placement.SeedFromUploadID(meta.UploadID)
	names := make([]string, len(meta.Buckets))
	for i, b := range meta.Buckets {
		names[i] = b.BucketName
	}
	bucketName := placement.NewRoundRobinPlacer().ComputePlacement(names, seed, shard)
	store := stores[bucketName]
	key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
	raw, ok := store.Get(key)
	if !ok {
		t.Fatalf("shard %d object missing before corruption", shard)
	}
	store.Put(key, raw[:len(raw)-1])
}

// TestDownloadToFile_ProgressBar_FinishesOnSuccessExitsOnFailure covers
// C5 for the download path: the bar fills to 100% only when the
// download actually succeeds, and is exited in place - never showing
// 100% - on a stripe-unrecoverable failure.
func TestDownloadToFile_ProgressBar_FinishesOnSuccessExitsOnFailure(t *testing.T) {
	svc, stores := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("progress "), 2000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/progress-download.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()
	loud := captureStderr(t, func() {
		outputPath := filepath.Join(outDir, "ok.bin")
		if err := downloadToFile(ctx, key, outputPath, false); err != nil {
			t.Fatalf("downloadToFile: %v", err)
		}
	})
	if !strings.Contains(loud, "100%") {
		t.Errorf("expected the download bar to reach 100%% on success, got: %q", loud)
	}

	metas, err := svc.ListFiles(ctx, filepath.Dir(key))
	if err != nil {
		t.Fatalf("ListFiles: %v", err)
	}
	var meta domain.ObjectMetadata
	for _, m := range metas {
		if m.FileName == filepath.Base(key) {
			meta = m
		}
	}
	if meta.UploadID == "" {
		t.Fatalf("could not find metadata for %s", key)
	}
	// More than parity_shards (2) shards truncated: every stripe is
	// unrecoverable from the start.
	corruptShardWholesale(t, stores, meta, 0)
	corruptShardWholesale(t, stores, meta, 1)
	corruptShardWholesale(t, stores, meta, 2)

	failed := captureStderr(t, func() {
		outputPath := filepath.Join(outDir, "fail.bin")
		if err := downloadToFile(ctx, key, outputPath, false); err == nil {
			t.Fatal("expected an error downloading with more than parity_shards shards corrupted")
		}
	})
	if strings.Contains(failed, "100%") {
		t.Errorf("expected the download bar not to reach 100%% on failure, got: %q", failed)
	}
}

// TestDownloadToFile_ProgressBarWritesToStderrUnlessQuiet covers item 9:
// a progress bar appears on stderr for a download unless --quiet is set.
func TestDownloadToFile_ProgressBarWritesToStderrUnlessQuiet(t *testing.T) {
	svc, _ := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("progress "), 2000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/progress-bar.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()

	loud := captureStderr(t, func() {
		outputPath := filepath.Join(outDir, "loud.bin")
		if err := downloadToFile(ctx, key, outputPath, false); err != nil {
			t.Fatalf("downloadToFile (not quiet): %v", err)
		}
	})
	if loud == "" {
		t.Error("expected progress bar output on stderr when not quiet, got none")
	}
	if !strings.Contains(loud, "%") {
		t.Errorf("expected the download bar to show a percentage (its total set from metadata), got: %q", loud)
	}

	quietOut := captureStderr(t, func() {
		outputPath := filepath.Join(outDir, "quiet.bin")
		if err := downloadToFile(ctx, key, outputPath, true); err != nil {
			t.Fatalf("downloadToFile (quiet): %v", err)
		}
	})
	if quietOut != "" {
		t.Errorf("expected no stderr output with --quiet, got: %q", quietOut)
	}
}

// fakeRawDownloader is a rawDownloader whose DownloadFromRepository
// simply calls fn, for driving runDownloadRaw in tests without a real
// S3/GCS backend.
type fakeRawDownloader struct {
	fn func(ctx context.Context, bucketName, key string, dest io.WriterAt, providerType objectstore.RepositoryType, region string) error
}

func (f *fakeRawDownloader) DownloadFromRepository(ctx context.Context, bucketName, key string, dest io.WriterAt, providerType objectstore.RepositoryType, region string) error {
	return f.fn(ctx, bucketName, key, dest, providerType, region)
}

// assertFileUnchanged checks that path still has exactly wantData and
// wantMode, for verifying a failed/rejected raw download never touched
// an existing destination.
func assertFileUnchanged(t *testing.T, path string, wantData []byte, wantMode os.FileMode) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile %s: %v", path, err)
	}
	if !bytes.Equal(got, wantData) {
		t.Errorf("destination %s bytes changed: got %q, want %q", path, got, wantData)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat %s: %v", path, err)
	}
	if info.Mode().Perm() != wantMode {
		t.Errorf("destination %s mode changed: got %v, want %v", path, info.Mode().Perm(), wantMode)
	}
}

// TestRawDownloadValidationPreservesOutput covers the "Invalid request
// preserves destination" scenario: an invalid URL, a missing required
// S3 region, or a nonregular destination must all fail before the
// backend is ever called or any temporary file is created, leaving
// existing destination bytes and permissions unchanged.
func TestRawDownloadValidationPreservesOutput(t *testing.T) {
	ctx := context.Background()

	t.Run("invalid URL", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		existing := []byte("existing bytes")
		if err := os.WriteFile(outputPath, existing, 0o640); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		called := false
		downloader := &fakeRawDownloader{fn: func(context.Context, string, string, io.WriterAt, objectstore.RepositoryType, string) error {
			called = true
			return nil
		}}
		if err := runDownloadRaw(ctx, downloader, "not-a-url", outputPath, true, ""); err == nil {
			t.Fatal("expected an error for an invalid URL")
		}
		if called {
			t.Error("backend download must not be called for an invalid URL")
		}
		assertFileUnchanged(t, outputPath, existing, 0o640)
		if partials := listPartialFiles(t, outDir); len(partials) != 0 {
			t.Errorf("expected no .partial files created, found: %v", partials)
		}
	})

	t.Run("missing S3 region", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		existing := []byte("existing bytes")
		if err := os.WriteFile(outputPath, existing, 0o640); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		called := false
		downloader := &fakeRawDownloader{fn: func(context.Context, string, string, io.WriterAt, objectstore.RepositoryType, string) error {
			called = true
			return nil
		}}
		if err := runDownloadRaw(ctx, downloader, "s3://bucket/key", outputPath, true, ""); err == nil {
			t.Fatal("expected an error for a missing S3 region")
		}
		if called {
			t.Error("backend download must not be called when the required S3 region is missing")
		}
		assertFileUnchanged(t, outputPath, existing, 0o640)
	})

	t.Run("nonregular output", func(t *testing.T) {
		outDir := t.TempDir()
		fifoPath := filepath.Join(outDir, "out-fifo")
		if err := syscall.Mkfifo(fifoPath, 0o640); err != nil {
			t.Fatalf("Mkfifo: %v", err)
		}

		called := false
		downloader := &fakeRawDownloader{fn: func(context.Context, string, string, io.WriterAt, objectstore.RepositoryType, string) error {
			called = true
			return nil
		}}
		if err := runDownloadRaw(ctx, downloader, "gs://bucket/key", fifoPath, true, ""); err == nil {
			t.Fatal("expected an error for a nonregular destination")
		}
		if called {
			t.Error("backend download must not be called for a nonregular destination")
		}
		info, err := os.Lstat(fifoPath)
		if err != nil {
			t.Fatalf("Lstat: %v", err)
		}
		if info.Mode()&os.ModeNamedPipe == 0 {
			t.Error("the FIFO was replaced instead of being left alone")
		}
		if partials := listPartialFiles(t, outDir); len(partials) != 0 {
			t.Errorf("expected no .partial files created, found: %v", partials)
		}
	})
}

// TestRawDownloadFailureRemovesPartialAndPreservesOutput covers
// "Failed transfer preserves destination": once the backend has
// written some bytes and then fails or observes cancellation, any
// existing output is unchanged, a previously absent output stays
// absent, and the sibling partial file is removed - for both the S3
// and GCS routes.
func TestRawDownloadFailureRemovesPartialAndPreservesOutput(t *testing.T) {
	writePartialThenFail := func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
		if _, err := dest.WriteAt([]byte("partial bytes"), 0); err != nil {
			return err
		}
		return fmt.Errorf("simulated backend failure")
	}

	for _, url := range []string{"s3://bucket/key", "gs://bucket/key"} {
		t.Run(url, func(t *testing.T) {
			outDir := t.TempDir()
			outputPath := filepath.Join(outDir, "out.bin")
			region := ""
			if strings.HasPrefix(url, "s3://") {
				region = "us-east-1"
			}

			downloader := &fakeRawDownloader{fn: writePartialThenFail}
			if err := runDownloadRaw(context.Background(), downloader, url, outputPath, true, region); err == nil {
				t.Fatal("expected an error")
			}
			if _, statErr := os.Stat(outputPath); !os.IsNotExist(statErr) {
				t.Errorf("expected outputPath to remain absent, stat error = %v", statErr)
			}
			if partials := listPartialFiles(t, outDir); len(partials) != 0 {
				t.Errorf("expected no .partial files left behind, found: %v", partials)
			}
		})
	}

	t.Run("preserves pre-existing output", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		existing := []byte("old content")
		if err := os.WriteFile(outputPath, existing, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		downloader := &fakeRawDownloader{fn: writePartialThenFail}
		if err := runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, true, ""); err == nil {
			t.Fatal("expected an error")
		}
		assertFileUnchanged(t, outputPath, existing, 0o644)
		if partials := listPartialFiles(t, outDir); len(partials) != 0 {
			t.Errorf("expected no .partial files left behind, found: %v", partials)
		}
	})

	t.Run("cancellation", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		cctx, cancel := context.WithCancel(context.Background())

		downloader := &fakeRawDownloader{fn: func(ctx context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
			if _, err := dest.WriteAt([]byte("partial bytes"), 0); err != nil {
				return err
			}
			cancel()
			return ctx.Err()
		}}
		if err := runDownloadRaw(cctx, downloader, "gs://bucket/key", outputPath, true, ""); err == nil {
			t.Fatal("expected an error for cancellation")
		}
		if _, statErr := os.Stat(outputPath); !os.IsNotExist(statErr) {
			t.Errorf("expected outputPath to remain absent after cancellation, stat error = %v", statErr)
		}
		if partials := listPartialFiles(t, outDir); len(partials) != 0 {
			t.Errorf("expected no .partial files left behind, found: %v", partials)
		}
	})
}

// TestRawDownloadPublishesStagedFileWithExpectedMode covers
// "Successful raw publication": a successful download to a new file,
// an existing regular file, or an existing directory argument must
// only make the final bytes appear via rename, follow the mode rules,
// expand a directory argument with the key's basename, create missing
// parents, and leave no partial behind - for both the S3 and GCS
// routes.
func TestRawDownloadPublishesStagedFileWithExpectedMode(t *testing.T) {
	data := []byte("the downloaded bytes")
	newDownloader := func() rawDownloader {
		return &fakeRawDownloader{fn: func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
			_, err := dest.WriteAt(data, 0)
			return err
		}}
	}

	for _, url := range []string{"s3://bucket/key.bin", "gs://bucket/key.bin"} {
		t.Run(url+" new file with missing parents", func(t *testing.T) {
			root := t.TempDir()
			outputPath := filepath.Join(root, "missing", "parent", "out.bin")
			region := ""
			if strings.HasPrefix(url, "s3://") {
				region = "us-east-1"
			}
			if err := runDownloadRaw(context.Background(), newDownloader(), url, outputPath, true, region); err != nil {
				t.Fatalf("runDownloadRaw: %v", err)
			}
			got, err := os.ReadFile(outputPath)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Error("content mismatch")
			}
			info, err := os.Stat(outputPath)
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			if info.Mode().Perm() != defaultFileMode().Perm() {
				t.Errorf("new file mode = %v, want %v", info.Mode().Perm(), defaultFileMode().Perm())
			}
			if partials := listPartialFiles(t, filepath.Dir(outputPath)); len(partials) != 0 {
				t.Errorf("expected no .partial files left behind, found: %v", partials)
			}
		})
	}

	t.Run("existing regular file keeps its mode", func(t *testing.T) {
		root := t.TempDir()
		outputPath := filepath.Join(root, "out.bin")
		const existingMode = 0o640
		if err := os.WriteFile(outputPath, []byte("old"), existingMode); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if err := os.Chmod(outputPath, existingMode); err != nil {
			t.Fatalf("Chmod: %v", err)
		}

		if err := runDownloadRaw(context.Background(), newDownloader(), "gs://bucket/key.bin", outputPath, true, ""); err != nil {
			t.Fatalf("runDownloadRaw: %v", err)
		}
		got, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if !bytes.Equal(got, data) {
			t.Error("content mismatch")
		}
		info, err := os.Stat(outputPath)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if info.Mode().Perm() != os.FileMode(existingMode) {
			t.Errorf("overwritten file mode = %v, want %v", info.Mode().Perm(), os.FileMode(existingMode))
		}
	})

	t.Run("directory argument appends key basename", func(t *testing.T) {
		root := t.TempDir()
		if err := runDownloadRaw(context.Background(), newDownloader(), "gs://bucket/some/key.bin", root, true, ""); err != nil {
			t.Fatalf("runDownloadRaw: %v", err)
		}
		outputPath := filepath.Join(root, "key.bin")
		got, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if !bytes.Equal(got, data) {
			t.Error("content mismatch")
		}
		if partials := listPartialFiles(t, root); len(partials) != 0 {
			t.Errorf("expected no .partial files left behind, found: %v", partials)
		}
	})
}

// TestRawDownloadFinalizationFailurePreservesOutput covers "Raw
// finalization failure": a chmod/sync/close/rename error after a
// successful backend transfer must still report failure, preserve any
// previous output, and remove the partial file. This forces the
// failure in Chmod by having the fake backend close the destination
// file itself (while running inside stageDownload's temp-file scope),
// so stageDownload's own Chmod on that fd fails deterministically -
// never touching the directory's permissions, which would have also
// blocked the cleanup this test checks for.
func TestRawDownloadFinalizationFailurePreservesOutput(t *testing.T) {
	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	existing := []byte("previous output")
	if err := os.WriteFile(outputPath, existing, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	downloader := &fakeRawDownloader{fn: func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
		if _, err := dest.WriteAt([]byte("new bytes"), 0); err != nil {
			return err
		}
		f, ok := dest.(*os.File)
		if !ok {
			t.Fatalf("expected dest to be the raw *os.File in quiet mode, got %T", dest)
		}
		return f.Close()
	}}

	if err := runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, true, ""); err == nil {
		t.Fatal("expected a finalization error")
	}

	assertFileUnchanged(t, outputPath, existing, 0o644)
	if partials := listPartialFiles(t, outDir); len(partials) != 0 {
		t.Errorf("expected the partial file to be removed after a finalization failure, found: %v", partials)
	}
}

// fakeBar is a progressCloser that also implements Reset and
// ChangeMax64, recording exactly what gatedProgress forwards to it -
// for testing gatedProgress's own gating/accounting logic directly,
// independent of the real schollz renderer's text output.
type fakeBar struct {
	current, max int64
	finished     bool
}

func (f *fakeBar) Write(p []byte) (int, error) {
	f.current += int64(len(p))
	return len(p), nil
}
func (f *fakeBar) Finish() error {
	f.finished = true
	f.current = f.max
	return nil
}
func (f *fakeBar) Exit() error { return nil }
func (f *fakeBar) Reset()      { f.current = 0 }
func (f *fakeBar) ChangeMax64(total int64) {
	f.max = total
}

// percent reports the fake renderer's own displayed percentage, or -1
// if it has no known max - mirroring how a real percentage-based
// renderer would compute it from current/max.
func (f *fakeBar) percent() float64 {
	if f.max <= 0 {
		return -1
	}
	return float64(f.current) / float64(f.max) * 100
}

// TestTransferProgressGatesSmallTotalsAndRetryResets covers "Total
// changes and retries preserve the completion gate": gatedProgress
// must keep the renderer's displayed percentage at or below 99% no
// matter how many bytes it receives - including a one-byte total, a
// large total where naive "reserve one byte" rounding would still show
// 100%, a total learned after writes started in unknown mode, and a
// Reset between retry attempts - and only the renderer's own Finish
// may show 100%.
func TestTransferProgressGatesSmallTotalsAndRetryResets(t *testing.T) {
	t.Run("one-byte total never reaches completion before Finish", func(t *testing.T) {
		fb := &fakeBar{max: 1}
		g := newGatedProgress(fb, 1)
		if n, err := g.Write([]byte{0}); err != nil || n != 1 {
			t.Fatalf("Write = (%d, %v), want (1, nil)", n, err)
		}
		if p := fb.percent(); p >= 100 {
			t.Errorf("renderer shows %v%% before Finish, want < 100", p)
		}
		if err := g.Finish(); err != nil {
			t.Fatalf("Finish: %v", err)
		}
		if p := fb.percent(); p != 100 {
			t.Errorf("renderer shows %v%% after Finish, want 100", p)
		}
	})

	t.Run("large total never rounds to completion before Finish", func(t *testing.T) {
		const total = 1_000_000
		fb := &fakeBar{max: total}
		g := newGatedProgress(fb, total)
		if n, err := g.Write(make([]byte, total)); err != nil || n != total {
			t.Fatalf("Write = (%d, %v), want (%d, nil)", n, err, total)
		}
		if p := fb.percent(); p > 99 {
			t.Errorf("renderer shows %v%% before Finish, want <= 99 (not rounded up to 100)", p)
		}
		if err := g.Finish(); err != nil {
			t.Fatalf("Finish: %v", err)
		}
		if p := fb.percent(); p != 100 {
			t.Errorf("renderer shows %v%% after Finish, want 100", p)
		}
	})

	t.Run("learning the total later retains exact accounting", func(t *testing.T) {
		fb := &fakeBar{max: -1}
		g := newGatedProgress(fb, -1)

		if n, err := g.Write([]byte("hello")); err != nil || n != 5 {
			t.Fatalf("Write (unknown total) = (%d, %v), want (5, nil)", n, err)
		}
		if fb.current != 5 {
			t.Errorf("unknown-total write forwarded %d bytes, want exactly 5", fb.current)
		}

		g.ChangeMax64(10)
		if fb.max != 10 {
			t.Errorf("ChangeMax64 was not forwarded to the renderer: max = %d, want 10", fb.max)
		}

		if n, err := g.Write([]byte("abcde")); err != nil || n != 5 {
			t.Fatalf("Write (known total) = (%d, %v), want (5, nil)", n, err)
		}
		if p := fb.percent(); p > 99 {
			t.Errorf("renderer shows %v%% before Finish, want <= 99", p)
		}
	})

	t.Run("reset for a retry clears shown but keeps the total", func(t *testing.T) {
		const total = 100
		fb := &fakeBar{max: total}
		g := newGatedProgress(fb, total)

		g.Write(make([]byte, total))
		if p := fb.percent(); p > 99 {
			t.Errorf("renderer shows %v%% before Finish, want <= 99", p)
		}

		g.Reset()
		if fb.current != 0 {
			t.Errorf("Reset did not clear the renderer's current bytes: got %d", fb.current)
		}
		if g.total != total {
			t.Errorf("Reset changed the known total: got %d, want %d", g.total, total)
		}

		g.Write(make([]byte, total))
		if p := fb.percent(); p > 99 {
			t.Errorf("renderer shows %v%% before Finish on the retry, want <= 99", p)
		}
		if err := g.Finish(); err != nil {
			t.Fatalf("Finish: %v", err)
		}
		if p := fb.percent(); p != 100 {
			t.Errorf("renderer shows %v%% after Finish, want 100", p)
		}
	})
}

// TestTransferProgressQuietPreservesSuccessOutput covers "Quiet
// download": a download run with quiet false and then quiet true must
// emit progress on stderr only for the first, while both still
// download the correct content.
func TestTransferProgressQuietPreservesSuccessOutput(t *testing.T) {
	svc, _ := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("progress "), 2000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/quiet-preserves.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()
	loudPath := filepath.Join(outDir, "loud.bin")
	var loudErr error
	loudOut := captureStderr(t, func() {
		loudErr = downloadToFile(ctx, key, loudPath, false)
	})
	if loudErr != nil {
		t.Fatalf("downloadToFile (not quiet): %v", loudErr)
	}
	if loudOut == "" {
		t.Error("expected progress output on stderr when not quiet, got none")
	}

	quietPath := filepath.Join(outDir, "quiet.bin")
	var quietErr error
	quietOut := captureStderr(t, func() {
		quietErr = downloadToFile(ctx, key, quietPath, true)
	})
	if quietErr != nil {
		t.Fatalf("downloadToFile (quiet): %v", quietErr)
	}
	if quietOut != "" {
		t.Errorf("expected no stderr output with quiet, got: %q", quietOut)
	}

	gotLoud, err := os.ReadFile(loudPath)
	if err != nil {
		t.Fatalf("ReadFile (loud): %v", err)
	}
	gotQuiet, err := os.ReadFile(quietPath)
	if err != nil {
		t.Fatalf("ReadFile (quiet): %v", err)
	}
	if !bytes.Equal(gotLoud, data) {
		t.Error("loud download: content mismatch")
	}
	if !bytes.Equal(gotQuiet, data) {
		t.Error("quiet download: content mismatch")
	}
}

// recordingProgressCloser wraps the real progressCloser newProgressBar
// would have returned and counts Finish/Exit calls, so a test can
// assert the gated lifecycle directly - exactly one Finish on
// success, exactly one Exit on failure - independent of what the
// renderer's own text happens to show: an unknown-total spinner, for
// instance, never prints "100%" even on a correct Finish, so a
// text-only check cannot distinguish it from a mutant that calls
// Finish on failure instead of Exit.
type recordingProgressCloser struct {
	progressCloser
	finishes, exits int

	mu           sync.Mutex
	bytesWritten int
}

// Write counts every byte passed to it - including a byte range
// written more than once, e.g. by a retried body attempt replaying an
// offset (see design decision 8: this migration does not introduce a
// unique-byte counter, so a replay is expected to count again) -
// before forwarding to the wrapped renderer. Embedding progressCloser
// would otherwise promote its own Write directly, bypassing this
// count entirely. download-raw's destination can receive concurrent
// WriteAt calls (see progressWriterAt), each of which calls this
// Write, so the counter needs its own lock independent of whatever
// synchronization the wrapped renderer provides.
func (r *recordingProgressCloser) Write(p []byte) (int, error) {
	r.mu.Lock()
	r.bytesWritten += len(p)
	r.mu.Unlock()
	if r.progressCloser != nil {
		return r.progressCloser.Write(p)
	}
	return len(p), nil
}

func (r *recordingProgressCloser) BytesWritten() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bytesWritten
}

func (r *recordingProgressCloser) Finish() error {
	r.finishes++
	if r.progressCloser != nil {
		return r.progressCloser.Finish()
	}
	return nil
}

func (r *recordingProgressCloser) Exit() error {
	r.exits++
	if r.progressCloser != nil {
		return r.progressCloser.Exit()
	}
	return nil
}

// Reset and ChangeMax64 forward to the wrapped renderer, if it
// supports them - embedding only promotes progressCloser's own
// methods (Write/Finish/Exit), not these, so without forwarding them
// DownloadFile's ProgressTotal check and a retry's Reset would
// silently do nothing against a recordingProgressCloser.
func (r *recordingProgressCloser) Reset() {
	if rs, ok := r.progressCloser.(interface{ Reset() }); ok {
		rs.Reset()
	}
}

func (r *recordingProgressCloser) ChangeMax64(total int64) {
	if cm, ok := r.progressCloser.(interface{ ChangeMax64(int64) }); ok {
		cm.ChangeMax64(total)
	}
}

// withRecordingProgress substitutes newProgressBarFn for the duration
// of a test, returning a recorder that wraps whatever the real
// newProgressBar builds for that call.
func withRecordingProgress(t *testing.T) *recordingProgressCloser {
	t.Helper()
	rec := &recordingProgressCloser{}
	orig := newProgressBarFn
	newProgressBarFn = func(size int64, quiet bool, description string) progressCloser {
		rec.progressCloser = orig(size, quiet, description)
		return rec
	}
	t.Cleanup(func() { newProgressBarFn = orig })
	return rec
}

// assertFinishExit checks a recordingProgressCloser's exact Finish/Exit
// counts against a successful or failed operation.
func assertFinishExit(t *testing.T, rec *recordingProgressCloser, wantFinishes, wantExits int) {
	t.Helper()
	if rec.finishes != wantFinishes || rec.exits != wantExits {
		t.Errorf("Finish/Exit calls = %d/%d, want %d/%d", rec.finishes, rec.exits, wantFinishes, wantExits)
	}
}

// TestTransferProgressFinishesOnlyAfterOperationSuccess covers
// "Success and failure bar lifecycle": every transfer helper must
// call Finish exactly once on success and Exit exactly once on
// failure - including after every input byte has already been
// consumed, and for a raw transfer that must wait for both backend
// commit and finalization before it can ever finish.
func TestTransferProgressFinishesOnlyAfterOperationSuccess(t *testing.T) {
	t.Run("upload success", func(t *testing.T) {
		svc, _ := withTestFileService(t)
		data := bytes.Repeat([]byte("u"), 50000)
		srcPath := filepath.Join(t.TempDir(), "src.bin")
		if err := os.WriteFile(srcPath, data, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		src, err := os.Open(srcPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer src.Close()

		prev := fileService
		fileService = svc
		defer func() { fileService = prev }()

		rec := withRecordingProgress(t)
		out := captureStderr(t, func() {
			if err := uploadFile(context.Background(), "unittest/finish-upload-ok.bin", src, int64(len(data)), service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}, false); err != nil {
				t.Fatalf("uploadFile: %v", err)
			}
		})
		if !strings.Contains(out, "100%") {
			t.Errorf("expected a completion marker after a successful upload, got: %q", out)
		}
		assertFinishExit(t, rec, 1, 0)
	})

	t.Run("upload failure after all bytes consumed", func(t *testing.T) {
		// A metadata publication failure happens after every shard has
		// been uploaded (so every source byte has already reached
		// progress) and is never retried - a fast, deterministic way to
		// exercise "all bytes consumed, then fails" without depending on
		// the service package's unexported retry backoff.
		registry := placement.NewBucketRegistry()
		for _, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
			if err := registry.RegisterBucket(name, memstore.New(name, "s3")); err != nil {
				t.Fatalf("register bucket %s: %v", name, err)
			}
		}
		prev := fileService
		fileService = service.NewFileService(registry, &failingCreateMetadataRepo{memMetadataRepo: newMemMetadataRepo()}, placement.RoundRobinStrategy)
		defer func() { fileService = prev }()

		data := bytes.Repeat([]byte("u"), 50000)
		srcPath := filepath.Join(t.TempDir(), "src.bin")
		if err := os.WriteFile(srcPath, data, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		src, err := os.Open(srcPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer src.Close()

		rec := withRecordingProgress(t)
		out := captureStderr(t, func() {
			if err := uploadFile(context.Background(), "unittest/finish-upload-fail.bin", src, int64(len(data)), service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}, false); err == nil {
				t.Fatal("expected an error from a metadata publication failure")
			}
		})
		if strings.Contains(out, "100%") {
			t.Errorf("progress displayed completion despite a failed upload, got: %q", out)
		}
		assertFinishExit(t, rec, 0, 1)
	})

	t.Run("download success", func(t *testing.T) {
		svc, _ := withTestFileService(t)
		data := bytes.Repeat([]byte("d"), 50000)
		srcPath := filepath.Join(t.TempDir(), "src.bin")
		if err := os.WriteFile(srcPath, data, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		src, err := os.Open(srcPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		key := "unittest/finish-download-ok.bin"
		if err := svc.UploadFile(context.Background(), key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
			t.Fatalf("UploadFile: %v", err)
		}
		src.Close()

		outputPath := filepath.Join(t.TempDir(), "out.bin")
		rec := withRecordingProgress(t)
		out := captureStderr(t, func() {
			if err := downloadToFile(context.Background(), key, outputPath, false); err != nil {
				t.Fatalf("downloadToFile: %v", err)
			}
		})
		if !strings.Contains(out, "100%") {
			t.Errorf("expected a completion marker after a successful download, got: %q", out)
		}
		assertFinishExit(t, rec, 1, 0)
	})

	t.Run("download failure", func(t *testing.T) {
		withTestFileService(t)
		outputPath := filepath.Join(t.TempDir(), "out.bin")
		rec := withRecordingProgress(t)
		out := captureStderr(t, func() {
			if err := downloadToFile(context.Background(), "unittest/does-not-exist.bin", outputPath, false); err == nil {
				t.Fatal("expected an error downloading a key with no metadata")
			}
		})
		if strings.Contains(out, "100%") {
			t.Errorf("progress displayed completion despite a failed download, got: %q", out)
		}
		assertFinishExit(t, rec, 0, 1)
	})

	t.Run("raw transfer waits for backend commit and finalization", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		downloader := &fakeRawDownloader{fn: func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
			// The backend commits all bytes - a naive renderer would
			// already show 100% here - but finalization (forced below)
			// still has to succeed before the operation is done.
			if _, err := dest.WriteAt([]byte("all the bytes"), 0); err != nil {
				return err
			}
			// Not quiet here, so dest is a *progressWriterAt wrapping the
			// real *os.File; unwrap it to force the file closed early.
			pw, ok := dest.(*progressWriterAt)
			if !ok {
				t.Fatalf("expected dest to be a *progressWriterAt, got %T", dest)
			}
			f, ok := pw.w.(*os.File)
			if !ok {
				t.Fatalf("expected the wrapped writer to be *os.File, got %T", pw.w)
			}
			return f.Close()
		}}

		rec := withRecordingProgress(t)
		var downloadErr error
		out := captureStderr(t, func() {
			downloadErr = runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, false, "")
		})
		if downloadErr == nil {
			t.Fatal("expected a finalization error")
		}
		if strings.Contains(out, "100%") {
			t.Errorf("progress displayed completion despite a finalization failure after backend commit, got: %q", out)
		}
		assertFinishExit(t, rec, 0, 1)
	})

	t.Run("raw transfer success", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		downloader := &fakeRawDownloader{fn: func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
			_, err := dest.WriteAt([]byte("all the bytes"), 0)
			return err
		}}

		rec := withRecordingProgress(t)
		var downloadErr error
		captureStderr(t, func() {
			downloadErr = runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, false, "")
		})
		if downloadErr != nil {
			t.Fatalf("runDownloadRaw: %v", downloadErr)
		}
		// The raw download bar is an unknown-total spinner, which never
		// prints "100%" even on success - Finish/Exit counts are the
		// only way to tell a correct completion from a mutant that
		// calls Finish on failure (or skips it on success).
		assertFinishExit(t, rec, 1, 0)
	})

	t.Run("concurrent and replayed WriteAt calls land correctly", func(t *testing.T) {
		// transfermanager's ranges-mode download issues several
		// concurrent WriteAt calls at different offsets (one per
		// in-flight range), and a retried body attempt replays a
		// WriteAt at an offset already written. progressWriterAt sits
		// between that and the real destination file on every
		// download-raw call (quiet=false here), so it must pass every
		// concurrent and replayed write through to the file
		// correctly - not drop, reorder, or corrupt any of them -
		// while only its own progress count is allowed to grow on a
		// replay (see design decision 8: raw retries can count bytes
		// again, same as before this migration; no unique-byte
		// counter is introduced).
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")

		const chunkSize = 4096
		const chunks = 6
		want := make([]byte, chunkSize*chunks)
		for i := range want {
			want[i] = byte(i % 256)
		}

		downloader := &fakeRawDownloader{fn: func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
			var wg sync.WaitGroup
			for i := 0; i < chunks; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					off := int64(i * chunkSize)
					if _, err := dest.WriteAt(want[off:off+chunkSize], off); err != nil {
						t.Errorf("concurrent WriteAt at offset %d: %v", off, err)
					}
				}(i)
			}
			wg.Wait()

			// A retried body attempt replays chunk 2's bytes at the
			// same offset, after every concurrent write has already
			// landed - the same data, not a correction.
			replayOff := int64(2 * chunkSize)
			if _, err := dest.WriteAt(want[replayOff:replayOff+chunkSize], replayOff); err != nil {
				t.Errorf("replayed WriteAt at offset %d: %v", replayOff, err)
			}
			return nil
		}}

		rec := withRecordingProgress(t)
		var downloadErr error
		captureStderr(t, func() {
			downloadErr = runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, false, "")
		})
		if downloadErr != nil {
			t.Fatalf("runDownloadRaw: %v", downloadErr)
		}
		assertFinishExit(t, rec, 1, 0)

		got, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("output file content is wrong after concurrent and replayed writes (got %d bytes, want %d)", len(got), len(want))
		}

		// 7 writes of chunkSize (4096) each: the 6 concurrent chunks
		// plus the replay, which counts again - progressWriterAt
		// reports every WriteAt call's bytes exactly once, regardless
		// of whether that range was already written (see design
		// decision 8).
		wantBytes := 7 * chunkSize
		if got := rec.BytesWritten(); got != wantBytes {
			t.Errorf("progress byte count = %d, want %d (7 writes of %d bytes)", got, wantBytes, chunkSize)
		}
	})
}

// fakeRawUploader is a rawUploader whose UploadToRepository simply
// calls fn, for driving runUploadRaw in tests without a real S3/GCS
// backend.
type fakeRawUploader struct {
	fn func(ctx context.Context, bucketName, key string, reader io.Reader, providerType objectstore.RepositoryType, region string, options objectstore.UploadOptions) error
}

func (f *fakeRawUploader) UploadToRepository(ctx context.Context, bucketName, key string, reader io.Reader, providerType objectstore.RepositoryType, region string, options objectstore.UploadOptions) error {
	return f.fn(ctx, bucketName, key, reader, providerType, region, options)
}

// countingProgressBar is a progressCloser that counts the bytes it
// receives and how many times Finish/Exit were called, for a test
// asserting that only a non-quiet upload actually wraps its source
// with a counting progress writer.
type countingProgressBar struct {
	mu              sync.Mutex
	written         int
	finishes, exits int
}

func (b *countingProgressBar) Write(p []byte) (int, error) {
	b.mu.Lock()
	b.written += len(p)
	b.mu.Unlock()
	return len(p), nil
}

func (b *countingProgressBar) Finish() error {
	b.mu.Lock()
	b.finishes++
	b.mu.Unlock()
	return nil
}

func (b *countingProgressBar) Exit() error {
	b.mu.Lock()
	b.exits++
	b.mu.Unlock()
	return nil
}

// TestRawUploadPassesKnownSizeWithAndWithoutProgress covers "Quiet and
// visible progress receive the same length" and "Empty raw file":
// upload-raw must obtain a regular source file's size before wrapping
// it for progress, and forward that exact byte count - including zero
// for an empty file - to raw service identically whether or not a
// progress bar is shown, for both supported provider URLs. It also
// covers the same scenario's "only the non-quiet reader counts
// progress": a real (non-substituted-to-always-be-non-nil) progressCloser
// double is installed per call, exactly mirroring newProgressBar's own
// nil-for-quiet behavior, so a quiet upload that still produced a
// counting bar - or a visible upload whose bar never actually saw the
// bytes - would be caught here.
func TestRawUploadPassesKnownSizeWithAndWithoutProgress(t *testing.T) {
	cases := []struct {
		name string
		body []byte
		url  string
	}{
		{"nonempty/s3", []byte("some raw upload content"), "s3://bucket/key"},
		{"nonempty/gs", []byte("some raw upload content"), "gs://bucket/key"},
		{"empty/s3", nil, "s3://bucket/key"},
		{"empty/gs", nil, "gs://bucket/key"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srcPath := filepath.Join(t.TempDir(), "src.bin")
			if err := os.WriteFile(srcPath, c.body, 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}

			orig := newProgressBarFn
			t.Cleanup(func() { newProgressBarFn = orig })

			var sizes []*int64
			var bodies [][]byte
			var bars []*countingProgressBar // bars[i] stays nil for the quiet call
			for _, quiet := range []bool{false, true} {
				var bar *countingProgressBar
				newProgressBarFn = func(size int64, q bool, description string) progressCloser {
					if q {
						return nil
					}
					bar = &countingProgressBar{}
					return bar
				}

				uploader := &fakeRawUploader{fn: func(_ context.Context, _, _ string, reader io.Reader, _ objectstore.RepositoryType, _ string, options objectstore.UploadOptions) error {
					data, err := io.ReadAll(reader)
					if err != nil {
						t.Fatalf("ReadAll: %v", err)
					}
					sizes = append(sizes, options.Size)
					bodies = append(bodies, data)
					return nil
				}}
				var dest string
				var err error
				captureStderr(t, func() {
					dest, err = runUploadRaw(context.Background(), uploader, srcPath, c.url, quiet, "us-east-1")
				})
				if err != nil {
					t.Fatalf("runUploadRaw (quiet=%v): %v", quiet, err)
				}
				if dest == "" {
					t.Errorf("runUploadRaw (quiet=%v): expected a non-empty destination on success", quiet)
				}
				bars = append(bars, bar)
			}

			if len(sizes) != 2 || sizes[0] == nil || sizes[1] == nil {
				t.Fatalf("expected a known (non-nil) size in both modes, got %v", sizes)
			}
			if *sizes[0] != *sizes[1] || *sizes[0] != int64(len(c.body)) {
				t.Errorf("options.Size: visible=%d quiet=%d, want both %d", *sizes[0], *sizes[1], len(c.body))
			}
			if !bytes.Equal(bodies[0], c.body) || !bytes.Equal(bodies[1], c.body) {
				t.Errorf("uploaded bytes: visible=%q quiet=%q, want both %q", bodies[0], bodies[1], c.body)
			}

			visibleBar, quietBar := bars[0], bars[1]
			if visibleBar == nil {
				t.Fatal("visible-progress mode never created a progress bar")
			}
			if visibleBar.written != len(c.body) {
				t.Errorf("visible-progress bar counted %d bytes, want %d (the source was never actually teed through it)", visibleBar.written, len(c.body))
			}
			if visibleBar.finishes != 1 {
				t.Errorf("visible-progress bar Finish called %d times, want exactly 1", visibleBar.finishes)
			}
			if visibleBar.exits != 0 {
				t.Errorf("visible-progress bar Exit called %d times, want 0 on success", visibleBar.exits)
			}
			if quietBar != nil {
				t.Errorf("quiet mode created a progress bar (counted %d bytes); want none at all", quietBar.written)
			}
		})
	}
}

// TestRawUploadProgressFinishesOnlyAfterSuccess covers "upload-raw
// uses the gated progress lifecycle": upload-raw must share the same
// success-gated progress helper as the other transfer commands - the
// bar finishes exactly once on success and exits without completing
// on failure, even though its total is known upfront (unlike
// download-raw's unknown-total spinner).
func TestRawUploadProgressFinishesOnlyAfterSuccess(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, []byte("all the bytes"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	t.Run("success", func(t *testing.T) {
		uploader := &fakeRawUploader{fn: func(context.Context, string, string, io.Reader, objectstore.RepositoryType, string, objectstore.UploadOptions) error {
			return nil
		}}
		rec := withRecordingProgress(t)
		var dest string
		var err error
		captureStderr(t, func() {
			dest, err = runUploadRaw(context.Background(), uploader, srcPath, "s3://bucket/key", false, "us-east-1")
		})
		if err != nil {
			t.Fatalf("runUploadRaw: %v", err)
		}
		if dest != "s3://bucket/key" {
			t.Errorf("dest = %q, want %q", dest, "s3://bucket/key")
		}
		assertFinishExit(t, rec, 1, 0)
	})

	t.Run("failure after transferring all bytes", func(t *testing.T) {
		uploader := &fakeRawUploader{fn: func(_ context.Context, _, _ string, reader io.Reader, _ objectstore.RepositoryType, _ string, _ objectstore.UploadOptions) error {
			if _, err := io.Copy(io.Discard, reader); err != nil {
				t.Fatalf("io.Copy: %v", err)
			}
			return fmt.Errorf("simulated backend failure")
		}}
		rec := withRecordingProgress(t)
		var err error
		captureStderr(t, func() {
			_, err = runUploadRaw(context.Background(), uploader, srcPath, "gs://bucket/key", false, "")
		})
		if err == nil {
			t.Fatal("expected a backend failure")
		}
		assertFinishExit(t, rec, 0, 1)
	})
}

// TestUploadProgressNeverCompletesOnMetadataFailure covers "Metadata
// publication fails after transfer": once every source byte has been
// transferred but CreateMetadata fails, captured rendered progress
// must never reach completion, and the command must report failure.
type failingCreateMetadataRepo struct {
	*memMetadataRepo
}

func (r *failingCreateMetadataRepo) CreateMetadata(_ context.Context, _ domain.ObjectMetadata) (domain.ObjectMetadata, error) {
	return domain.ObjectMetadata{}, fmt.Errorf("simulated metadata publication failure")
}

func TestUploadProgressNeverCompletesOnMetadataFailure(t *testing.T) {
	registry := placement.NewBucketRegistry()
	for _, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
		if err := registry.RegisterBucket(name, memstore.New(name, "s3")); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	prev := fileService
	fileService = service.NewFileService(registry, &failingCreateMetadataRepo{memMetadataRepo: newMemMetadataRepo()}, placement.RoundRobinStrategy)
	t.Cleanup(func() { fileService = prev })

	data := bytes.Repeat([]byte("m"), 100000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	out := captureStderr(t, func() {
		err := uploadFile(context.Background(), "unittest/meta-fail.bin", src, int64(len(data)), service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}, false)
		if err == nil {
			t.Fatal("expected an error from a metadata publication failure")
		}
	})
	if strings.Contains(out, "100%") {
		t.Errorf("progress displayed completion despite a metadata publication failure, got: %q", out)
	}
}

// TestDownloadProgressNeverCompletesOnHashFailure covers "Hash
// verification fails after reconstruction": once a download has
// written the full original byte count but the stored hash doesn't
// match, captured rendered progress must never report completion, and
// any existing output must be preserved.
func TestDownloadProgressNeverCompletesOnHashFailure(t *testing.T) {
	registry := placement.NewBucketRegistry()
	for _, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
		if err := registry.RegisterBucket(name, memstore.New(name, "s3")); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	metaRepo := newMemMetadataRepo()
	prev := fileService
	fileService = service.NewFileService(registry, metaRepo, placement.RoundRobinStrategy)
	t.Cleanup(func() { fileService = prev })

	ctx := context.Background()
	data := bytes.Repeat([]byte("h"), 100000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	key := "unittest/hash-fail.bin"
	if err := fileService.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	src.Close()

	prefix, fileName := domain.SplitKey(key)
	meta, err := metaRepo.GetMetadata(ctx, prefix, fileName)
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	meta.FileSHA256 = strings.Repeat("0", len(meta.FileSHA256))
	if _, err := metaRepo.CreateMetadata(ctx, meta); err != nil {
		t.Fatalf("CreateMetadata (corrupting hash): %v", err)
	}

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	existing := []byte("previous output")
	if err := os.WriteFile(outputPath, existing, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	out := captureStderr(t, func() {
		if err := downloadToFile(ctx, key, outputPath, false); err == nil {
			t.Fatal("expected a hash mismatch error")
		}
	})
	if strings.Contains(out, "100%") {
		t.Errorf("progress displayed completion despite a hash mismatch, got: %q", out)
	}
	assertFileUnchanged(t, outputPath, existing, 0o644)
	if partials := listPartialFiles(t, outDir); len(partials) != 0 {
		t.Errorf("expected no .partial files left behind, found: %v", partials)
	}
}

// TestDownloadProgressNeverCompletesOnFinalizationFailure covers "File
// publication fails after verification": once download verification
// (the hash check) has succeeded, a subsequent chmod, sync, close, or
// rename failure must still prevent completion from ever being shown
// and must fail the operation. This forces the failure in Chmod by
// closing the destination file from within the transfer step itself -
// the same technique TestRawDownloadFinalizationFailurePreservesOutput
// uses for the raw path - exercising stageDownload directly, the
// helper downloadToFile itself uses.
func TestDownloadProgressNeverCompletesOnFinalizationFailure(t *testing.T) {
	registry := placement.NewBucketRegistry()
	for _, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
		if err := registry.RegisterBucket(name, memstore.New(name, "s3")); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	svc := service.NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	data := bytes.Repeat([]byte("z"), 100000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	key := "unittest/finalize-fail.bin"
	if err := svc.UploadFile(context.Background(), key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	src.Close()

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	existing := []byte("previous output")
	if err := os.WriteFile(outputPath, existing, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var downloadErr error
	out := captureStderr(t, func() {
		bar := newProgressBar(-1, false, "downloading")
		downloadErr = stageDownload(outputPath, func(f *os.File) error {
			if err := svc.DownloadFile(context.Background(), key, f, bar); err != nil {
				return err
			}
			// Verification (the hash check inside DownloadFile) already
			// passed; force the subsequent Chmod to fail.
			return f.Close()
		})
		if downloadErr != nil {
			if bar != nil {
				bar.Exit()
			}
		} else if bar != nil {
			bar.Finish()
		}
	})
	if downloadErr == nil {
		t.Fatal("expected a finalization error")
	}
	if strings.Contains(out, "100%") {
		t.Errorf("progress displayed completion despite a finalization failure, got: %q", out)
	}
	assertFileUnchanged(t, outputPath, existing, 0o644)
	if partials := listPartialFiles(t, outDir); len(partials) != 0 {
		t.Errorf("expected the partial file to be removed after a finalization failure, found: %v", partials)
	}
}

// TestRawDownloadStreamingProgressAndPublication covers "Streaming
// backend completion gates publication": while a multi-write raw
// backend has written every piece but is still waiting before
// reporting success, the output must stay staged (absent, with a
// sibling partial file) and, in visible-progress mode, the bar must
// already count those bytes without showing completion; only once the
// backend reports success does rename and progress completion happen,
// in both quiet and visible-progress mode.
func TestRawDownloadStreamingProgressAndPublication(t *testing.T) {
	pieces := [][]byte{[]byte("first piece-"), []byte("second piece-"), []byte("third piece")}
	var want []byte
	for _, p := range pieces {
		want = append(want, p...)
	}

	for _, quiet := range []bool{true, false} {
		t.Run(fmt.Sprintf("quiet=%v", quiet), func(t *testing.T) {
			outDir := t.TempDir()
			outputPath := filepath.Join(outDir, "out.bin")
			started := make(chan struct{})
			release := make(chan struct{})

			downloader := &fakeRawDownloader{fn: func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
				off := int64(0)
				for _, p := range pieces {
					if _, err := dest.WriteAt(p, off); err != nil {
						return err
					}
					off += int64(len(p))
				}
				close(started)
				<-release
				return nil
			}}

			var rec *recordingProgressCloser
			if !quiet {
				rec = withRecordingProgress(t)
			}

			done := make(chan error, 1)
			captureStderr(t, func() {
				go func() {
					done <- runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, quiet, "")
				}()

				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for the backend to write every piece")
				}

				// Backend completion is still pending at this point:
				// the output must stay staged.
				if _, statErr := os.Stat(outputPath); !os.IsNotExist(statErr) {
					t.Errorf("expected outputPath to remain absent while backend completion is pending, stat error = %v", statErr)
				}
				if partials := listPartialFiles(t, outDir); len(partials) != 1 {
					t.Errorf("expected exactly one staged partial file while pending, found: %v", partials)
				}
				if rec != nil {
					if got := rec.BytesWritten(); got != len(want) {
						t.Errorf("visible progress counted %d bytes while pending, want %d (every written piece, without finishing)", got, len(want))
					}
					if rec.finishes != 0 {
						t.Errorf("progress Finish was called %d times before backend success, want 0", rec.finishes)
					}
				}

				close(release)
				select {
				case err := <-done:
					if err != nil {
						t.Fatalf("runDownloadRaw: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("runDownloadRaw did not return after backend success")
				}
			})

			got, err := os.ReadFile(outputPath)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Error("content mismatch")
			}
			if partials := listPartialFiles(t, outDir); len(partials) != 0 {
				t.Errorf("expected no .partial files left behind, found: %v", partials)
			}
			if rec != nil {
				assertFinishExit(t, rec, 1, 0)
			}
		})
	}
}

// TestRawDownloadLateIntegrityFailurePreservesOutput covers
// "Integrity failure after all streamed bytes": once a raw backend has
// written every byte and then reports an integrity error, the command
// must return that error, preserve any previous output (or keep an
// absent output absent), remove the partial file, and exit progress
// without ever reporting successful completion.
func TestRawDownloadLateIntegrityFailurePreservesOutput(t *testing.T) {
	integrityErr := errors.New("simulated integrity check failure")
	writeAllThenFail := func(_ context.Context, _, _ string, dest io.WriterAt, _ objectstore.RepositoryType, _ string) error {
		if _, err := dest.WriteAt([]byte("every streamed byte"), 0); err != nil {
			return err
		}
		return integrityErr
	}

	t.Run("previously absent output stays absent, quiet", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		downloader := &fakeRawDownloader{fn: writeAllThenFail}
		if err := runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, true, ""); !errors.Is(err, integrityErr) {
			t.Fatalf("err = %v, want it to wrap %v", err, integrityErr)
		}
		if _, statErr := os.Stat(outputPath); !os.IsNotExist(statErr) {
			t.Errorf("expected outputPath to remain absent, stat error = %v", statErr)
		}
		if partials := listPartialFiles(t, outDir); len(partials) != 0 {
			t.Errorf("expected no .partial files left behind, found: %v", partials)
		}
	})

	t.Run("previous output preserved, visible progress exits without completion", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "out.bin")
		existing := []byte("previous output")
		if err := os.WriteFile(outputPath, existing, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		downloader := &fakeRawDownloader{fn: writeAllThenFail}
		rec := withRecordingProgress(t)
		var downloadErr error
		out := captureStderr(t, func() {
			downloadErr = runDownloadRaw(context.Background(), downloader, "gs://bucket/key", outputPath, false, "")
		})
		if !errors.Is(downloadErr, integrityErr) {
			t.Fatalf("err = %v, want it to wrap %v", downloadErr, integrityErr)
		}
		assertFileUnchanged(t, outputPath, existing, 0o644)
		if partials := listPartialFiles(t, outDir); len(partials) != 0 {
			t.Errorf("expected no .partial files left behind, found: %v", partials)
		}
		if strings.Contains(out, "100%") {
			t.Errorf("progress displayed completion despite a late integrity failure, got: %q", out)
		}
		assertFinishExit(t, rec, 0, 1)
	})
}
