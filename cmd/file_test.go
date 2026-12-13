package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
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
