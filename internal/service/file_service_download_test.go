package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
)

// countingRepo is an in-memory ObjectRepository that records how many times
// Download was called per key, and lets a test inject a failure or an
// artificial delay for specific keys. It is used to regress #11 (chunked
// downloads not stopping early) and #12 (downloadShards refilling past the
// number of shards actually needed).
type countingRepo struct {
	mu          sync.Mutex
	bucketName  string
	storageType string
	objects     map[string][]byte
	downloads   map[string]int
	fail        map[string]bool
	delay       map[string]time.Duration
}

func newCountingRepo(bucketName, storageType string) *countingRepo {
	return &countingRepo{
		bucketName:  bucketName,
		storageType: storageType,
		objects:     make(map[string][]byte),
		downloads:   make(map[string]int),
		fail:        make(map[string]bool),
		delay:       make(map[string]time.Duration),
	}
}

func (r *countingRepo) Upload(_ context.Context, key string, reader io.Reader, _ bool) (string, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	r.objects[key] = data
	r.mu.Unlock()
	return r.bucketName + "/" + key, nil
}

func (r *countingRepo) Download(ctx context.Context, key string, dest io.WriterAt, _ bool) error {
	r.mu.Lock()
	r.downloads[key]++
	fail := r.fail[key]
	delay := r.delay[key]
	data := cloneBytes(r.objects[key])
	r.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if fail {
		return fmt.Errorf("injected failure for key %s", key)
	}
	if data == nil {
		return fmt.Errorf("object not found: %s", key)
	}
	_, err := dest.WriteAt(data, 0)
	return err
}

func (r *countingRepo) Delete(_ context.Context, key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.objects, key)
	return nil
}

func (r *countingRepo) DeletePrefix(_ context.Context, prefix string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k := range r.objects {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			delete(r.objects, k)
		}
	}
	return nil
}

func (r *countingRepo) GetBucketName() string  { return r.bucketName }
func (r *countingRepo) GetStorageType() string { return r.storageType }

// FailKey configures every future Download call for key to fail.
func (r *countingRepo) FailKey(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail[key] = true
}

// DelayKey makes Download sleep for d (or return early on context
// cancellation) before serving key.
func (r *countingRepo) DelayKey(key string, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.delay[key] = d
}

// DownloadCount returns how many times Download was called for key.
func (r *countingRepo) DownloadCount(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.downloads[key]
}

// newCountingTestFileService builds a FileService backed by two
// countingRepo buckets and a real round-robin placer, returning the service,
// the two repos (needed to inject failures/delays and inspect per-key
// download counts), and a context helper is left to each test.
func newCountingTestFileService(t *testing.T) (*FileService, *countingRepo, *countingRepo) {
	t.Helper()
	repoA := newCountingRepo("bucket-a", "s3")
	repoB := newCountingRepo("bucket-b", "gcs")
	placer := placement.NewRoundRobinPlacer()
	// Register under each repo's own bucketName so ShardStorage.BucketName
	// (set from the placer's registry key during upload) can be matched
	// straight back to the owning countingRepo in repoForBucket below.
	if err := placer.RegisterBucket(repoA.bucketName, repoA); err != nil {
		t.Fatalf("register bucket a: %v", err)
	}
	if err := placer.RegisterBucket(repoB.bucketName, repoB); err != nil {
		t.Fatalf("register bucket b: %v", err)
	}
	metaRepo := newMemMetadataRepo()
	return NewFileService(placer, metaRepo), repoA, repoB
}

// repoForBucket returns the countingRepo backing bucketName.
func repoForBucket(repoA, repoB *countingRepo, bucketName string) *countingRepo {
	if bucketName == repoA.bucketName {
		return repoA
	}
	return repoB
}

// shardDownloadTotal sums the download count across every shard in shards,
// and fails the test if any shard at index >= dataShards (a parity shard)
// was fetched at all.
func shardDownloadTotal(t *testing.T, shards []domain.ShardStorage, dataShards int, repoA, repoB *countingRepo, allowParity bool) int {
	t.Helper()
	total := 0
	for i, ss := range shards {
		count := repoForBucket(repoA, repoB, ss.BucketName).DownloadCount(ss.Key)
		total += count
		if !allowParity && i >= dataShards && count != 0 {
			t.Errorf("parity shard at index %d was fetched (count=%d) but should not have been", i, count)
		}
	}
	return total
}

func TestDownloadFile_Healthy_NonChunked_ExactlyKDownloadsNoParity(t *testing.T) {
	const dataShards, parityShards, concurrency = 4, 2, 3
	fileService, repoA, repoB := newCountingTestFileService(t)
	fileService.SetConcurrency(concurrency)
	ctx := context.Background()

	data := makeTestData(5000)
	key := "unittest/healthy-legacy.bin"

	if err := fileService.UploadFile(ctx, key, bytes.NewReader(data), true, dataShards, parityShards, concurrency, 0, "none"); err != nil {
		t.Fatalf("UploadFile failed: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata failed: %v", err)
	}

	var buf bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &buf, true, true, false); err != nil {
		t.Fatalf("DownloadFile failed: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("downloaded data mismatch: got %d bytes, want %d", buf.Len(), len(data))
	}

	total := shardDownloadTotal(t, meta.ShardHashes, dataShards, repoA, repoB, false)
	if total != dataShards {
		t.Errorf("expected exactly %d shard downloads, got %d", dataShards, total)
	}
}

func TestDownloadFile_Healthy_Chunked_ExactlyKDownloadsNoParity(t *testing.T) {
	const dataShards, parityShards, concurrency = 4, 2, 3
	fileService, repoA, repoB := newCountingTestFileService(t)
	fileService.SetConcurrency(concurrency)
	ctx := context.Background()

	// 2500 bytes with a 1000-byte fixed chunk size -> chunks of 1000, 1000,
	// 500 bytes (a short last chunk).
	data := makeTestData(2500)
	key := "unittest/healthy-chunked.bin"

	if err := fileService.UploadFileChunked(ctx, key, bytes.NewReader(data), true, dataShards, parityShards, concurrency, 1000, ChunkMethodFixed); err != nil {
		t.Fatalf("UploadFileChunked failed: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata failed: %v", err)
	}
	if len(meta.Chunks) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(meta.Chunks))
	}

	var buf bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &buf, true, true, true); err != nil {
		t.Fatalf("DownloadFile failed: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("downloaded data mismatch: got %d bytes, want %d", buf.Len(), len(data))
	}

	for _, chunk := range meta.Chunks {
		total := shardDownloadTotal(t, chunk.Shards, dataShards, repoA, repoB, false)
		if total != dataShards {
			t.Errorf("chunk %d: expected exactly %d shard downloads, got %d", chunk.ChunkIndex, dataShards, total)
		}
	}
}

func TestDownloadFile_Chunked_OneDataShardFails_ParityFetchedOnlyForThatChunk(t *testing.T) {
	const dataShards, parityShards, concurrency = 4, 2, 3
	fileService, repoA, repoB := newCountingTestFileService(t)
	fileService.SetConcurrency(concurrency)
	ctx := context.Background()

	data := makeTestData(2500)
	key := "unittest/one-fail-chunked.bin"

	if err := fileService.UploadFileChunked(ctx, key, bytes.NewReader(data), true, dataShards, parityShards, concurrency, 1000, ChunkMethodFixed); err != nil {
		t.Fatalf("UploadFileChunked failed: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata failed: %v", err)
	}
	if len(meta.Chunks) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(meta.Chunks))
	}

	// Fail the first data shard of the middle chunk only.
	failedChunk := meta.Chunks[1]
	failedShard := failedChunk.Shards[0]
	repoForBucket(repoA, repoB, failedShard.BucketName).FailKey(failedShard.Key)

	var buf bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &buf, true, true, true); err != nil {
		t.Fatalf("DownloadFile failed: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("downloaded data mismatch: got %d bytes, want %d", buf.Len(), len(data))
	}

	for _, chunk := range meta.Chunks {
		if chunk.ChunkIndex == failedChunk.ChunkIndex {
			// This chunk lost one data shard, so exactly one parity shard
			// must have been fetched to replace it: dataShards+1 downloads
			// total (the failed attempt counts as a download too).
			total := shardDownloadTotal(t, chunk.Shards, dataShards, repoA, repoB, true)
			if total != dataShards+1 {
				t.Errorf("failed chunk: expected %d shard downloads, got %d", dataShards+1, total)
			}
			parityFetched := 0
			for i := dataShards; i < len(chunk.Shards); i++ {
				ss := chunk.Shards[i]
				if repoForBucket(repoA, repoB, ss.BucketName).DownloadCount(ss.Key) > 0 {
					parityFetched++
				}
			}
			if parityFetched != 1 {
				t.Errorf("failed chunk: expected exactly 1 parity shard fetched, got %d", parityFetched)
			}
			continue
		}
		total := shardDownloadTotal(t, chunk.Shards, dataShards, repoA, repoB, false)
		if total != dataShards {
			t.Errorf("healthy chunk %d: expected exactly %d shard downloads, got %d", chunk.ChunkIndex, dataShards, total)
		}
	}
}

func TestDownloadFile_Chunked_MFailuresTolerated_MPlus1Fails(t *testing.T) {
	const dataShards, parityShards, concurrency = 4, 2, 3
	ctx := context.Background()

	t.Run("m=parityShards failures still succeed", func(t *testing.T) {
		fileService, repoA, repoB := newCountingTestFileService(t)
		fileService.SetConcurrency(concurrency)

		data := makeTestData(1000)
		key := "unittest/m-fail-ok.bin"
		if err := fileService.UploadFileChunked(ctx, key, bytes.NewReader(data), true, dataShards, parityShards, concurrency, 2000, ChunkMethodFixed); err != nil {
			t.Fatalf("UploadFileChunked failed: %v", err)
		}
		meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
		if err != nil {
			t.Fatalf("GetMetadata failed: %v", err)
		}
		chunk := meta.Chunks[0]
		for i := 0; i < parityShards; i++ {
			ss := chunk.Shards[i]
			repoForBucket(repoA, repoB, ss.BucketName).FailKey(ss.Key)
		}

		var buf bytes.Buffer
		if err := fileService.DownloadFile(ctx, key, &buf, true, true, true); err != nil {
			t.Fatalf("expected success tolerating %d failures, got error: %v", parityShards, err)
		}
		if !bytes.Equal(buf.Bytes(), data) {
			t.Fatalf("downloaded data mismatch: got %d bytes, want %d", buf.Len(), len(data))
		}
	})

	t.Run("m+1 failures return ErrInsufficientShards", func(t *testing.T) {
		fileService, repoA, repoB := newCountingTestFileService(t)
		fileService.SetConcurrency(concurrency)

		data := makeTestData(1000)
		key := "unittest/m-plus-1-fail.bin"
		if err := fileService.UploadFileChunked(ctx, key, bytes.NewReader(data), true, dataShards, parityShards, concurrency, 2000, ChunkMethodFixed); err != nil {
			t.Fatalf("UploadFileChunked failed: %v", err)
		}
		meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
		if err != nil {
			t.Fatalf("GetMetadata failed: %v", err)
		}
		chunk := meta.Chunks[0]
		for i := 0; i < parityShards+1; i++ {
			ss := chunk.Shards[i]
			repoForBucket(repoA, repoB, ss.BucketName).FailKey(ss.Key)
		}

		var buf bytes.Buffer
		err = fileService.DownloadFile(ctx, key, &buf, true, true, true)
		if !errors.Is(err, zerrors.ErrInsufficientShards) {
			t.Fatalf("expected ErrInsufficientShards, got %v", err)
		}
	})
}

func TestDownloadShards_SlowDataShard_ConcurrencyBelowK_NoOverFetch(t *testing.T) {
	const dataShards, parityShards, concurrency = 4, 2, 2
	fileService, repoA, repoB := newCountingTestFileService(t)
	fileService.SetConcurrency(concurrency) // concurrency (2) < k (4)
	ctx := context.Background()

	data := makeTestData(4096)
	key := "unittest/slow-shard.bin"
	if err := fileService.UploadFile(ctx, key, bytes.NewReader(data), true, dataShards, parityShards, 3, 0, "none"); err != nil {
		t.Fatalf("UploadFile failed: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata failed: %v", err)
	}

	// Slow down one data shard (index 1) well past the time the other fast
	// data shards need to complete, to exercise the refill window.
	slow := meta.ShardHashes[1]
	repoForBucket(repoA, repoB, slow.BucketName).DelayKey(slow.Key, 150*time.Millisecond)

	var buf bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &buf, true, true, false); err != nil {
		t.Fatalf("DownloadFile failed: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("downloaded data mismatch: got %d bytes, want %d", buf.Len(), len(data))
	}

	total := shardDownloadTotal(t, meta.ShardHashes, dataShards, repoA, repoB, true)
	if total != dataShards {
		t.Errorf("expected exactly %d shard downloads despite concurrency(%d) < k(%d), got %d (over-fetch)", dataShards, concurrency, dataShards, total)
	}
}

func TestDownloadFile_Chunked_ContextCancellationStopsDownload(t *testing.T) {
	const dataShards, parityShards, concurrency = 4, 2, 3
	fileService, repoA, repoB := newCountingTestFileService(t)
	fileService.SetConcurrency(concurrency)
	bgCtx := context.Background()

	data := makeTestData(2000)
	key := "unittest/cancel-chunked.bin"
	if err := fileService.UploadFileChunked(bgCtx, key, bytes.NewReader(data), true, dataShards, parityShards, concurrency, 1000, ChunkMethodFixed); err != nil {
		t.Fatalf("UploadFileChunked failed: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(bgCtx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata failed: %v", err)
	}

	// Delay every shard of the first chunk so the download is still in
	// flight when the caller cancels.
	for _, ss := range meta.Chunks[0].Shards {
		repoForBucket(repoA, repoB, ss.BucketName).DelayKey(ss.Key, 2*time.Second)
	}

	ctx, cancel := context.WithCancel(bgCtx)
	errCh := make(chan error, 1)
	var buf bytes.Buffer
	go func() {
		errCh <- fileService.DownloadFile(ctx, key, &buf, true, true, true)
	}()

	time.Sleep(30 * time.Millisecond) // let the download start
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected DownloadFile to return an error after context cancellation")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("DownloadFile did not return promptly after context cancellation")
	}
}
