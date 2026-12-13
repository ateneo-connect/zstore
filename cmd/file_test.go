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

func (r *memMetadataRepo) UpdateMetadata(ctx context.Context, metadata domain.ObjectMetadata) (domain.ObjectMetadata, error) {
	return r.CreateMetadata(ctx, metadata)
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
	placer := placement.NewRoundRobinPlacer()
	stores := map[string]*memstore.Store{
		"bucket-a": memstore.New("bucket-a", "s3"),
		"bucket-b": memstore.New("bucket-b", "s3"),
		"bucket-c": memstore.New("bucket-c", "s3"),
	}
	for name, store := range stores {
		if err := placer.RegisterBucket(name, store); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	svc := service.NewFileService(placer, newMemMetadataRepo(), placement.RoundRobinStrategy)

	prev := fileService
	fileService = svc
	t.Cleanup(func() { fileService = prev })
	return svc, stores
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
