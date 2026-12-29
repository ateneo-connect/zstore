package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/service"
)

// readDecodeTraceLines parses path as JSON lines, returning every entry
// line and the final summary line separately.
func readDecodeTraceLines(t *testing.T, path string) ([]decodeTraceEntry, decodeTraceSummary) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()

	var raw []json.RawMessage
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var m json.RawMessage
		if err := json.Unmarshal(scanner.Bytes(), &m); err != nil {
			t.Fatalf("parse line %q: %v", scanner.Text(), err)
		}
		raw = append(raw, m)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan %s: %v", path, err)
	}
	if len(raw) == 0 {
		t.Fatalf("%s has no lines", path)
	}

	var summary decodeTraceSummary
	if err := json.Unmarshal(raw[len(raw)-1], &summary); err != nil {
		t.Fatalf("parse summary line: %v", err)
	}
	if !summary.Summary {
		t.Fatalf("last line is not a summary line: %s", raw[len(raw)-1])
	}

	entries := make([]decodeTraceEntry, 0, len(raw)-1)
	for _, m := range raw[:len(raw)-1] {
		var e decodeTraceEntry
		if err := json.Unmarshal(m, &e); err != nil {
			t.Fatalf("parse entry line: %v", err)
		}
		entries = append(entries, e)
	}
	return entries, summary
}

// TestDownloadToFile_DecodeTraceEnvSet_WritesJSONLinesWithSummary covers
// the happy path: ZSTORE_DECODE_TRACE set to a file path produces one
// JSON line per ReadBlock call, ending in a summary line.
func TestDownloadToFile_DecodeTraceEnvSet_WritesJSONLinesWithSummary(t *testing.T) {
	svc, _ := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("trace "), 1000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/decode-trace-ok.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	tracePath := filepath.Join(outDir, "trace.jsonl")
	t.Setenv(decodeTraceEnv, tracePath)

	if err := downloadToFile(ctx, key, outputPath, true); err != nil {
		t.Fatalf("downloadToFile: %v", err)
	}

	entries, summary := readDecodeTraceLines(t, tracePath)
	if len(entries) == 0 {
		t.Fatal("expected at least one trace entry for a successful download")
	}
	for _, e := range entries {
		if e.Kind != "data" {
			t.Errorf("entry %+v: kind = %q, want %q (no failures in this download)", e, e.Kind, "data")
		}
		if e.Err {
			t.Errorf("entry %+v: err = true, want false", e)
		}
		if e.Bytes != 16 {
			t.Errorf("entry %+v: bytes = %d, want 16 (the upload's block size)", e, e.Bytes)
		}
	}
	if summary.WallNS <= 0 {
		t.Errorf("summary.WallNS = %d, want > 0", summary.WallNS)
	}
	if len(summary.WaitNSBySource) == 0 {
		t.Error("summary.WaitNSBySource is empty, want one entry per data shard")
	}
	if len(summary.BlocksBySource) == 0 {
		t.Error("summary.BlocksBySource is empty, want one entry per data shard")
	}
}

// TestDownloadToFile_DecodeTraceEnvUnset_WritesNoFile covers the off
// switch: with ZSTORE_DECODE_TRACE unset, no trace file is written
// anywhere, and the download is unaffected.
func TestDownloadToFile_DecodeTraceEnvUnset_WritesNoFile(t *testing.T) {
	svc, _ := withTestFileService(t)
	ctx := context.Background()
	t.Setenv(decodeTraceEnv, "")

	data := bytes.Repeat([]byte("no trace "), 1000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/decode-trace-unset.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	if err := downloadToFile(ctx, key, outputPath, true); err != nil {
		t.Fatalf("downloadToFile: %v", err)
	}

	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if e.Name() != "out.bin" {
			t.Errorf("unexpected file %q in output dir with ZSTORE_DECODE_TRACE unset", e.Name())
		}
	}
}

// TestDownloadToFile_DecodeTraceEnvSet_WritesFileEvenOnFailure covers a
// download that fails unrecoverably: the trace file must still be
// written, with whatever entries were recorded before the failure plus
// a summary line.
func TestDownloadToFile_DecodeTraceEnvSet_WritesFileEvenOnFailure(t *testing.T) {
	svc, stores := withTestFileService(t)
	ctx := context.Background()

	data := bytes.Repeat([]byte("trace fail "), 2000)
	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	key := "unittest/decode-trace-fail.bin"
	if err := svc.UploadFile(ctx, key, src, service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}); err != nil {
		t.Fatalf("UploadFile: %v", err)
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

	outDir := t.TempDir()
	outputPath := filepath.Join(outDir, "out.bin")
	tracePath := filepath.Join(outDir, "trace.jsonl")
	t.Setenv(decodeTraceEnv, tracePath)

	if err := downloadToFile(ctx, key, outputPath, true); err == nil {
		t.Fatal("expected an error downloading with more than parity_shards shards corrupted")
	}

	_, summary := readDecodeTraceLines(t, tracePath)
	if !summary.Summary {
		t.Error("expected a summary line even though the download failed")
	}
}
