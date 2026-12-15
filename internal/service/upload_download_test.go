package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	log "github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
	"github.com/zzenonn/zstore/internal/striping"
)

// newTestFileService builds a FileService backed by named in-memory
// stores, returning direct access to each store so tests can inject
// failures (SetFailing, FailKey) or inspect which keys exist.
func newTestFileService(t *testing.T, bucketNames ...string) (*FileService, map[string]*memstore.Store) {
	t.Helper()
	registry := placement.NewBucketRegistry()
	stores := make(map[string]*memstore.Store, len(bucketNames))
	for i, name := range bucketNames {
		storageType := "s3"
		if i%2 == 1 {
			storageType = "gcs"
		}
		store := memstore.New(name, storageType)
		stores[name] = store
		if err := registry.RegisterBucket(name, store); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	return NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy), stores
}

func tempFileWithData(t *testing.T, data []byte) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "zstore-src-*")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	return f
}

func testParams() UploadParams {
	return UploadParams{
		DataShards:   4,
		ParityShards: 2,
		BlockSize:    16,
	}
}

// withUploadRetryBackoff replaces the package's uploadRetryBackoff for the
// duration of a test, restoring the original on cleanup, so a test that
// drives an upload through its retry attempts doesn't actually sleep for
// the real 1s/2s backoff.
func withUploadRetryBackoff(t *testing.T, f func(attempt int) time.Duration) {
	t.Helper()
	orig := uploadRetryBackoff
	uploadRetryBackoff = f
	t.Cleanup(func() { uploadRetryBackoff = orig })
}

// countingWriter is an io.Writer that only counts the bytes it
// receives, for checking that UploadParams.Progress / DownloadFile's
// progress parameter is driven by the whole file's byte count.
type countingWriter struct {
	mu sync.Mutex
	n  int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.n += int64(len(p))
	w.mu.Unlock()
	return len(p), nil
}

func (w *countingWriter) Count() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n
}

// TestUploadFile_ProgressReceivesBytesRead checks that UploadParams.Progress
// is driven by exactly the bytes the encoder reads from the source file
// (item 9: the upload progress bar counts bytes read, not bytes
// uploaded).
func TestUploadFile_ProgressReceivesBytesRead(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(1000)
	src := tempFileWithData(t, data)
	key := "unittest/progress-upload.bin"

	progress := &countingWriter{}
	p := testParams()
	p.Progress = progress
	if err := fileService.UploadFile(ctx, key, src, p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	if got, want := progress.Count(), int64(len(data)); got != want {
		t.Errorf("progress received %d bytes, want %d (the whole source file)", got, want)
	}
}

// resettableCountingWriter is a countingWriter that also implements
// Reset(), as *progressbar.ProgressBar does, and records every call plus
// the running total's peak, so a test can check UploadFile resets it at
// the start of each retry attempt instead of letting a later attempt's
// bytes pile on top of an earlier failed one's.
type resettableCountingWriter struct {
	countingWriter
	resets int
	peak   int64
}

func (w *resettableCountingWriter) Write(p []byte) (int, error) {
	n, err := w.countingWriter.Write(p)
	if c := w.Count(); c > w.peak {
		w.peak = c
	}
	return n, err
}

func (w *resettableCountingWriter) Reset() {
	w.countingWriter.mu.Lock()
	w.countingWriter.n = 0
	w.countingWriter.mu.Unlock()
	w.resets++
}

// TestUploadFile_ProgressResetsOnEachRetryAttempt covers C6: a progress
// sink that implements Reset() must be reset at the start of every
// attempt, including after a failed one, so a retry's bytes are never
// counted on top of the failed attempt's - the running total must never
// exceed the size of the file actually being read.
func TestUploadFile_ProgressResetsOnEachRetryAttempt(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 20 * time.Millisecond })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	stores["bucket-b"].SetFailing(true)
	go func() {
		time.Sleep(5 * time.Millisecond)
		stores["bucket-b"].SetFailing(false)
	}()

	data := makeTestData(900)
	src := tempFileWithData(t, data)
	key := "unittest/progress-reset.bin"

	progress := &resettableCountingWriter{}
	p := testParams()
	p.Progress = progress
	if err := fileService.UploadFile(ctx, key, src, p); err != nil {
		t.Fatalf("UploadFile with a bucket recovering within the retry limit: %v", err)
	}

	if progress.resets == 0 {
		t.Error("expected Progress.Reset() to be called at least once across retry attempts")
	}
	if progress.peak > int64(len(data)) {
		t.Errorf("progress total peaked at %d bytes, want at most %d (the file size): a failed attempt's bytes were not reset before the next attempt", progress.peak, len(data))
	}
	if got, want := progress.Count(), int64(len(data)); got != want {
		t.Errorf("progress ended at %d bytes, want %d", got, want)
	}
}

// TestDownloadFile_ProgressReceivesBytesWritten checks that DownloadFile's
// progress parameter is driven by exactly the bytes written to the
// destination (item 9: the download progress bar counts bytes written).
func TestDownloadFile_ProgressReceivesBytesWritten(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(1000)
	src := tempFileWithData(t, data)
	key := "unittest/progress-download.bin"
	if err := fileService.UploadFile(ctx, key, src, testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	var out bytes.Buffer
	progress := &countingWriter{}
	if err := fileService.DownloadFile(ctx, key, &out, progress); err != nil {
		t.Fatalf("DownloadFile: %v", err)
	}
	if got, want := progress.Count(), int64(len(data)); got != want {
		t.Errorf("progress received %d bytes, want %d (the whole output)", got, want)
	}
}

// countingProgressWithTotal is a countingWriter that also implements
// service.ProgressTotal, for checking that DownloadFile sets the total
// from the stored metadata's original size (the follow-up to item 9: a
// percentage bar, no extra metadata lookup in the caller).
type countingProgressWithTotal struct {
	countingWriter
	mu    sync.Mutex
	total int64
	calls int
}

func (w *countingProgressWithTotal) ChangeMax64(total int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.total = total
	w.calls++
}

func (w *countingProgressWithTotal) Total() (int64, int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.total, w.calls
}

// TestDownloadFile_ProgressTotalSetFromMetadata checks that DownloadFile
// sets a ProgressTotal-implementing progress sink's total from the
// stored metadata's original_size exactly once, so a caller (cmd) can
// build its bar before knowing the object's size and still get a
// percentage, without a separate metadata lookup.
func TestDownloadFile_ProgressTotalSetFromMetadata(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(1000)
	src := tempFileWithData(t, data)
	key := "unittest/progress-total.bin"
	if err := fileService.UploadFile(ctx, key, src, testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	var out bytes.Buffer
	progress := &countingProgressWithTotal{}
	if err := fileService.DownloadFile(ctx, key, &out, progress); err != nil {
		t.Fatalf("DownloadFile: %v", err)
	}
	total, calls := progress.Total()
	if calls != 1 {
		t.Errorf("ChangeMax64 called %d times, want exactly 1", calls)
	}
	if total != int64(len(data)) {
		t.Errorf("ChangeMax64 total = %d, want %d (the object's original size)", total, len(data))
	}
}

func TestUploadFile_DownloadRoundTrip(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(1000) // spans many stripes at BlockSize=16
	src := tempFileWithData(t, data)
	key := "unittest/roundtrip.bin"

	if err := fileService.UploadFile(ctx, key, src, testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if meta.FormatVersion != domain.FormatVersion {
		t.Fatalf("expected FormatVersion %d, got %d", domain.FormatVersion, meta.FormatVersion)
	}
	if meta.FileSHA256 == "" {
		t.Error("expected FileSHA256 to be populated")
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("round trip mismatch: got %d bytes, want %d", out.Len(), len(data))
	}
}

func TestUploadFile_DownloadWithDroppedShards(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(900)
	src := tempFileWithData(t, data)
	key := "unittest/drops.bin"
	p := testParams()

	if err := fileService.UploadFile(ctx, key, src, p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	// Drop up to parityShards (2) shards, one data and one parity index,
	// by deleting their stored objects outright.
	seed := placement.SeedFromUploadID(meta.UploadID)
	droppedKeys := 0
	for _, shard := range []int{0, p.DataShards} { // one data shard, one parity shard
		bucketName, err := fileService.shardBucket(meta, seed, shard)
		if err != nil {
			t.Fatalf("shardBucket: %v", err)
		}
		shardKey := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
		if err := stores[bucketName].Delete(ctx, shardKey); err != nil {
			t.Fatalf("drop shard: %v", err)
		}
		droppedKeys++
	}
	if droppedKeys != 2 {
		t.Fatalf("expected to drop 2 shards, dropped %d", droppedKeys)
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile after dropping 2 shards: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("round trip mismatch after drops: got %d bytes, want %d", out.Len(), len(data))
	}
}

// TestUploadFile_FailingBucketFailsAndCleansUp covers the fail-fast,
// whole-upload-retry design: a bucket that still fails on every attempt
// fails the whole upload after uploadRetryLimit attempts (naming the
// bucket), writes no metadata, and leaves no shards from any attempt
// behind once WaitForCleanup returns.
func TestUploadFile_FailingBucketFailsAndCleansUp(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	stores["bucket-b"].SetFailing(true)

	data := makeTestData(700)
	src := tempFileWithData(t, data)
	key := "unittest/failing-bucket.bin"

	err := fileService.UploadFile(ctx, key, src, testParams())
	if err == nil {
		t.Fatal("expected an error with one permanently failing bucket")
	}
	if !strings.Contains(err.Error(), "bucket-b") {
		t.Errorf("expected the error to name the failing bucket, got: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fileService.WaitForCleanup(waitCtx); err != nil {
		t.Fatalf("WaitForCleanup: %v", err)
	}

	for name, store := range stores {
		if store.Len() != 0 {
			t.Errorf("bucket %s should be empty after cleanup, has %d objects", name, store.Len())
		}
	}
	if _, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key)); err == nil {
		t.Error("expected no metadata item to be written for a failed upload")
	}
}

// accessDeniedUploadRepo wraps a *memstore.Store but always fails
// Upload with a non-retryable S3 error code, for the item 12 test
// below. It does not drain r: a real backend (S3's multipart uploader,
// say) can fail after reading only part of the body, while the shard's
// pipe writer is still blocked writing - the case C1 fixed, so this
// fake exercises it instead of hiding it behind a full drain.
type accessDeniedUploadRepo struct {
	*memstore.Store
}

func (r *accessDeniedUploadRepo) Upload(ctx context.Context, key string, rd io.Reader) (string, error) {
	return "", &smithy.GenericAPIError{Code: "AccessDenied", Message: "simulated access denied"}
}

// TestUploadFile_NonRetryableErrorFailsAfterOneAttempt covers item 12: a
// non-transient error (access denied) must fail the upload at once,
// without waiting out the retry backoff or trying a second attempt -
// unlike a retryable (plain, transient-looking) error, which the
// sibling TestUploadFile_FailingBucketFailsAndCleansUp already covers
// going through every attempt.
func TestUploadFile_NonRetryableErrorFailsAfterOneAttempt(t *testing.T) {
	// Long enough that the test would time out if the upload actually
	// waited through even one backoff to retry.
	withUploadRetryBackoff(t, func(int) time.Duration { return 10 * time.Second })

	registry := placement.NewBucketRegistry()
	stores := map[string]*memstore.Store{
		"bucket-a": memstore.New("bucket-a", "s3"),
		"bucket-c": memstore.New("bucket-c", "s3"),
	}
	deniedStore := memstore.New("bucket-b", "s3")
	if err := registry.RegisterBucket("bucket-a", stores["bucket-a"]); err != nil {
		t.Fatalf("register bucket-a: %v", err)
	}
	if err := registry.RegisterBucket("bucket-b", &accessDeniedUploadRepo{Store: deniedStore}); err != nil {
		t.Fatalf("register bucket-b: %v", err)
	}
	if err := registry.RegisterBucket("bucket-c", stores["bucket-c"]); err != nil {
		t.Fatalf("register bucket-c: %v", err)
	}
	fileService := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)
	ctx := context.Background()

	src := tempFileWithData(t, makeTestData(700))
	key := "unittest/access-denied.bin"

	start := time.Now()
	err := fileService.UploadFile(ctx, key, src, testParams())
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error with a non-retryable (access denied) bucket failure")
	}
	if !strings.Contains(err.Error(), "AccessDenied") {
		t.Errorf("expected the error to mention AccessDenied, got: %v", err)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("UploadFile took %s, want close to immediate (no retry backoff for a non-retryable error)", elapsed)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fileService.WaitForCleanup(waitCtx); err != nil {
		t.Fatalf("WaitForCleanup: %v", err)
	}
	if deniedStore.Len() != 0 || stores["bucket-a"].Len() != 0 || stores["bucket-c"].Len() != 0 {
		t.Error("expected no shards left behind after a non-retryable failure")
	}
}

// earlyDenyRepo models a backend that rejects the request after reading
// only the start of the body (S3's uploader reads one part, then
// CreateMultipartUpload/UploadPart is denied), i.e. it does NOT drain
// the body the way a fully-draining fake would - the encoder is left
// blocked mid-Write on this shard's pipe when Upload returns.
type earlyDenyRepo struct {
	*memstore.Store
	calls *int32
	mu    sync.Mutex
	ids   map[string]bool
}

func (r *earlyDenyRepo) Upload(ctx context.Context, key string, rd io.Reader) (string, error) {
	atomic.AddInt32(r.calls, 1)
	r.mu.Lock()
	r.ids[strings.Split(key, "/")[2]] = true // <prefix>/<file>/<upload_id>/shard_i
	r.mu.Unlock()
	buf := make([]byte, 36+4+8) // header + CRC + half a block: the encoder is now blocked mid-Write on this pipe
	io.ReadFull(rd, buf)
	return "", &smithy.GenericAPIError{Code: "AccessDenied", Message: "simulated access denied"}
}

// TestGoldfish_AccessDeniedWithoutDrainIsNotRetried covers C1 directly: a
// non-retryable error raced against the encoder's blocked pipe Write must
// still be reported as AccessDenied, and must not be retried.
func TestGoldfish_AccessDeniedWithoutDrainIsNotRetried(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	var calls int32
	registry := placement.NewBucketRegistry()
	registry.RegisterBucket("bucket-a", memstore.New("bucket-a", "s3"))
	deny := &earlyDenyRepo{Store: memstore.New("bucket-b", "s3"), calls: &calls, ids: map[string]bool{}}
	registry.RegisterBucket("bucket-b", deny)
	registry.RegisterBucket("bucket-c", memstore.New("bucket-c", "s3"))
	fs := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	src := tempFileWithData(t, makeTestData(64*1024))
	err := fs.UploadFile(context.Background(), "unittest/deny.bin", src, testParams())
	if err == nil {
		t.Fatal("expected error")
	}
	fs.WaitForCleanup(context.Background())
	deny.mu.Lock()
	attempts := len(deny.ids) // one upload_id per attempt
	deny.mu.Unlock()
	if !strings.Contains(err.Error(), "AccessDenied") || attempts != 1 {
		t.Fatalf("attempts=%d err=%v", attempts, err)
	}
}

// TestUploadFile_GoroutineLeakOnFailure checks that a failed upload
// leaves no goroutines behind: every pipe opened during upload is
// closed and every shard-upload goroutine is waited for on every return
// path (see upload's closePipes).
func TestUploadFile_GoroutineLeakOnFailure(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	stores["bucket-b"].SetFailing(true)

	runtime.GC()
	baseline := runtime.NumGoroutine()

	src := tempFileWithData(t, makeTestData(700))
	if err := fileService.UploadFile(ctx, "unittest/goroutine-leak.bin", src, testParams()); err == nil {
		t.Fatal("expected an error with one permanently failing bucket")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fileService.WaitForCleanup(waitCtx); err != nil {
		t.Fatalf("WaitForCleanup: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	var after int
	for {
		runtime.GC()
		after = runtime.NumGoroutine()
		if after <= baseline || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after > baseline {
		t.Errorf("goroutine count after failed upload = %d, want <= baseline %d", after, baseline)
	}
}

// countingUploadRepo wraps a *memstore.Store, counting the bytes its
// Upload call actually receives before its reader errors out (or EOFs),
// so a test can tell whether an upload stopped early rather than reading
// the whole source file for a shard that was never in trouble itself.
type countingUploadRepo struct {
	*memstore.Store
	mu        sync.Mutex
	bytesRead int64
}

func (r *countingUploadRepo) Upload(ctx context.Context, key string, rd io.Reader) (string, error) {
	n, err := io.Copy(io.Discard, rd)
	r.mu.Lock()
	r.bytesRead += n
	r.mu.Unlock()
	if err != nil {
		return "", err
	}
	return r.Store.GetBucketName() + "/" + key, nil
}

func (r *countingUploadRepo) BytesRead() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bytesRead
}

// TestUploadFile_EncodeStopsEarlyOnShardFailure checks that one shard
// failing immediately does not let Encode go on to read and encode the
// rest of the (here, deliberately large relative to one stripe) source
// file for the other, healthy shards: cancelling the upload context on
// failure must stop Encode within a stripe or two, not after the whole
// file.
func TestUploadFile_EncodeStopsEarlyOnShardFailure(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })

	registry := placement.NewBucketRegistry()
	healthy := &countingUploadRepo{Store: memstore.New("bucket-a", "s3")}
	failing := memstore.New("bucket-b", "s3")
	failing.SetFailing(true)
	if err := registry.RegisterBucket("bucket-a", healthy); err != nil {
		t.Fatalf("register bucket-a: %v", err)
	}
	if err := registry.RegisterBucket("bucket-b", failing); err != nil {
		t.Fatalf("register bucket-b: %v", err)
	}
	fileService := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	p := UploadParams{DataShards: 1, ParityShards: 1, BlockSize: 16}
	// Many stripes: if Encode did not stop early, the healthy shard would
	// receive on the order of this many bytes.
	data := makeTestData(10000 * int(p.BlockSize))
	src := tempFileWithData(t, data)

	ctx := context.Background()
	err := fileService.UploadFile(ctx, "unittest/encode-stops-early.bin", src, p)
	if err == nil {
		t.Fatal("expected an error with one permanently failing bucket")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fileService.WaitForCleanup(waitCtx); err != nil {
		t.Fatalf("WaitForCleanup: %v", err)
	}

	// Across all 3 retry attempts combined, the healthy shard should have
	// received only a small handful of blocks per attempt, nowhere near
	// the ~160,000 bytes (10,000 blocks) a full, un-aborted encode would
	// have sent it. A generous per-attempt allowance (100 blocks) absorbs
	// goroutine-scheduling slack without masking a real "read the whole
	// file" regression, which would blow past it by two orders of
	// magnitude.
	if got, limit := healthy.BytesRead(), int64(p.BlockSize)*100*int64(uploadRetryLimit); got > limit {
		t.Errorf("healthy shard received %d bytes before the upload gave up, want <= %d (a small handful of blocks per attempt): the encoder did not stop early", got, limit)
	}
}

// TestUploadFile_HashGoroutineStopsAndIsWaitedOn checks that the
// background SHA-256 goroutine has actually stopped - not just "will
// stop eventually" - by the time UploadFile returns an error, rather
// than leaking a goroutine that keeps reading the rest of the file in
// the background (see §4.8 / item 8a).
func TestUploadFile_HashGoroutineStopsAndIsWaitedOn(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	stores["bucket-b"].SetFailing(true)

	data := makeTestData(4 * 1024 * 1024)
	src := tempFileWithData(t, data)

	runtime.GC()
	baseline := runtime.NumGoroutine()

	if err := fileService.UploadFile(ctx, "unittest/hash-goroutine.bin", src, testParams()); err == nil {
		t.Fatal("expected an error with one permanently failing bucket")
	}

	// By the time UploadFile has returned, its hash goroutine must
	// already have stopped - checked immediately, with no grace period,
	// unlike TestUploadFile_GoroutineLeakOnFailure's polling loop.
	runtime.GC()
	if after := runtime.NumGoroutine(); after > baseline {
		t.Errorf("goroutine count right after UploadFile returned = %d, want <= baseline %d (hash goroutine not waited for)", after, baseline)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fileService.WaitForCleanup(waitCtx); err != nil {
		t.Fatalf("WaitForCleanup: %v", err)
	}
	for name, store := range stores {
		if store.Len() != 0 {
			t.Errorf("bucket %s should be empty after cleanup, has %d objects", name, store.Len())
		}
	}
}

// lenientRepo wraps a *memstore.Store with an Upload that always reports
// success, even when reading its input errored or was cut short partway
// - standing in for a hypothetical backend that doesn't propagate a read
// error - to check that such a shard can never mask a different shard's
// genuine failure (see §4.12 / item 8b: upload's single firstErr gate,
// not any one shard's own Upload return value, decides the attempt's
// outcome).
type lenientRepo struct {
	*memstore.Store
}

func (r *lenientRepo) Upload(_ context.Context, key string, rd io.Reader) (string, error) {
	_, _ = io.Copy(io.Discard, rd) // deliberately ignoring any read error
	return r.Store.GetBucketName() + "/" + key, nil
}

func TestUploadFile_LenientShardCannotMaskAnotherShardsFailure(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })

	registry := placement.NewBucketRegistry()
	if err := registry.RegisterBucket("bucket-a", memstore.New("bucket-a", "s3")); err != nil {
		t.Fatalf("register bucket-a: %v", err)
	}
	failing := memstore.New("bucket-b", "s3")
	failing.SetFailing(true)
	if err := registry.RegisterBucket("bucket-b", failing); err != nil {
		t.Fatalf("register bucket-b: %v", err)
	}
	if err := registry.RegisterBucket("bucket-c", &lenientRepo{Store: memstore.New("bucket-c", "gcs")}); err != nil {
		t.Fatalf("register bucket-c: %v", err)
	}
	fileService := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	ctx := context.Background()
	key := "unittest/lenient-shard.bin"
	src := tempFileWithData(t, makeTestData(700))
	if err := fileService.UploadFile(ctx, key, src, testParams()); err == nil {
		t.Fatal("expected an error: bucket-b genuinely fails, and a lenient bucket-c must not mask that")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fileService.WaitForCleanup(waitCtx); err != nil {
		t.Fatalf("WaitForCleanup: %v", err)
	}
	if _, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key)); err == nil {
		t.Error("expected no metadata item to be written when one shard genuinely failed")
	}
}

// TestUploadFile_BucketRecoversWithinRetryLimit covers the "retry the
// whole upload, then succeed" half of the same design: a bucket that
// fails only on the first attempt, and recovers before the upload retry
// limit is exhausted, must still let the upload succeed - and the failed
// first attempt's shards (under their own, different upload_id) must not
// be left behind once cleanup finishes.
func TestUploadFile_BucketRecoversWithinRetryLimit(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 20 * time.Millisecond })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	stores["bucket-b"].SetFailing(true)
	go func() {
		time.Sleep(5 * time.Millisecond)
		stores["bucket-b"].SetFailing(false)
	}()

	data := makeTestData(700)
	src := tempFileWithData(t, data)
	key := "unittest/bucket-recovers.bin"
	p := testParams()

	if err := fileService.UploadFile(ctx, key, src, p); err != nil {
		t.Fatalf("UploadFile with a bucket recovering within the retry limit: %v", err)
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch after the bucket recovered mid-upload")
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fileService.WaitForCleanup(waitCtx); err != nil {
		t.Fatalf("WaitForCleanup: %v", err)
	}
	total := p.DataShards + p.ParityShards
	stored := 0
	for _, store := range stores {
		stored += store.Len()
	}
	if stored != total {
		t.Errorf("stores hold %d shard objects after a recovered upload, want exactly %d (the successful attempt's, with no leftovers from the failed first attempt)", stored, total)
	}
}

// TestUploadFile_RetryCleansUpFailedAttemptBeforeNextAttempt covers C4: a
// successful retry must leave no shards from the failed first attempt
// behind, without the caller ever calling WaitForCleanup - cleanup of a
// retried attempt happens synchronously, before the next attempt starts,
// not in the background after UploadFile has already returned.
func TestUploadFile_RetryCleansUpFailedAttemptBeforeNextAttempt(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 20 * time.Millisecond })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	stores["bucket-b"].SetFailing(true)
	go func() {
		time.Sleep(5 * time.Millisecond)
		stores["bucket-b"].SetFailing(false)
	}()

	data := makeTestData(700)
	src := tempFileWithData(t, data)
	key := "unittest/retry-cleans-up-before-next-attempt.bin"
	p := testParams()

	if err := fileService.UploadFile(ctx, key, src, p); err != nil {
		t.Fatalf("UploadFile with a bucket recovering within the retry limit: %v", err)
	}

	// Deliberately no WaitForCleanup call: if cleanup of the failed first
	// attempt were still asynchronous, this check could race it and pass
	// by luck. Checking immediately proves it already happened.
	total := p.DataShards + p.ParityShards
	stored := 0
	for _, store := range stores {
		stored += store.Len()
	}
	if stored != total {
		t.Errorf("stores hold %d shard objects immediately after a recovered upload, want exactly %d (the successful attempt's, with no leftovers from the failed first attempt)", stored, total)
	}
}

// delayedDeleteRepo wraps a *memstore.Store but blocks every Delete call
// until proceed is closed, so a test can cancel a caller context while
// cleanup is still in flight before letting the delete actually run.
type delayedDeleteRepo struct {
	*memstore.Store
	proceed chan struct{}
}

func (r *delayedDeleteRepo) Delete(ctx context.Context, key string) error {
	<-r.proceed
	return r.Store.Delete(ctx, key)
}

// TestCleanupFailedUploadNow_SurvivesCallerContextCancel covers S2: if
// the caller cancels its context while cleanupFailedUploadNow is still
// deleting a failed attempt's shards between retries, the cleanup must
// still run to completion (bounded by cleanupTimeout) rather than abort
// and leave those shards behind - the retry loop has already given up by
// then and never schedules its own background cleanup for them.
func TestCleanupFailedUploadNow_SurvivesCallerContextCancel(t *testing.T) {
	registry := placement.NewBucketRegistry()
	store := memstore.New("bucket-a", "s3")
	proceed := make(chan struct{})
	delayed := &delayedDeleteRepo{Store: store, proceed: proceed}
	if err := registry.RegisterBucket("bucket-a", delayed); err != nil {
		t.Fatalf("register bucket-a: %v", err)
	}
	fileService := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	key := domain.ShardKey("unittest", "f.bin", "upid", 0)
	store.Put(key, []byte("shard data"))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		fileService.cleanupFailedUploadNow(ctx, "unittest", "f.bin", "upid", 0, []string{"bucket-a"}, 1)
		close(done)
	}()

	// Give the goroutine time to actually call Delete and block on
	// proceed before cancelling - the race detector, not a fixed sleep,
	// is what actually matters for correctness here; this only needs to
	// be long enough in practice.
	time.Sleep(20 * time.Millisecond)
	cancel()
	close(proceed)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanupFailedUploadNow did not return")
	}

	if store.Has(key) {
		t.Error("expected the shard to be deleted despite the caller's context being cancelled while cleanup was in flight")
	}
}

// slowConsumerRepo reads the body in bursts and pauses between them, like
// a multipart uploader that fills a part buffer and then blocks while the
// part is PUT. Bytes keep flowing; nothing is stalled - the old per-Write
// stall guard (see C3) used to fail this upload anyway, because it
// measured the uploader's per-burst latency rather than whether any
// progress was being made at all.
type slowConsumerRepo struct {
	*memstore.Store
	pause time.Duration
}

func (r *slowConsumerRepo) Upload(ctx context.Context, key string, rd io.Reader) (string, error) {
	buf := make([]byte, 256)
	var all []byte
	for {
		n, err := io.ReadFull(rd, buf)
		all = append(all, buf[:n]...)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return "", err
		}
		time.Sleep(r.pause) // "uploading a part"
	}
	r.Store.Put(key, all)
	return key, nil
}

// TestGoldfish_SlowButProgressingConsumerSucceeds covers C3: a shard
// upload whose consumer reads in slow bursts - a multipart uploader
// filling a part buffer, then blocking on the part PUT - must not be
// treated as stalled just because one burst's latency is high, as long
// as bytes are still moving.
func TestGoldfish_SlowButProgressingConsumerSucceeds(t *testing.T) {
	registry := placement.NewBucketRegistry()
	registry.RegisterBucket("a", &slowConsumerRepo{Store: memstore.New("a", "s3"), pause: 80 * time.Millisecond})
	fs := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)
	enc, err := striping.NewEncoder(4, 2, 16)
	if err != nil {
		t.Fatalf("NewEncoder: %v", err)
	}
	data := makeTestData(4096)
	f := tempFileWithData(t, data)
	err = fs.upload(context.Background(), uploadMeta{
		prefix: "p", fileName: "f", uploadID: "u", seed: 0, bucketNames: []string{"a"},
		file: f, length: int64(len(data)), dataShards: 4, parityShards: 2, blockSize: 16,
		encoder: enc,
	})
	if err != nil {
		t.Fatalf("slow-but-progressing consumer treated as stalled: %v", err)
	}
}

// TestUploadRetryBackoff_IsExponential checks the fixed 1s/2s backoff
// curve directly, without going through an upload.
func TestUploadRetryBackoff_IsExponential(t *testing.T) {
	if got, want := uploadRetryBackoff(2), 1*time.Second; got != want {
		t.Errorf("uploadRetryBackoff(2) = %s, want %s", got, want)
	}
	if got, want := uploadRetryBackoff(3), 2*time.Second; got != want {
		t.Errorf("uploadRetryBackoff(3) = %s, want %s", got, want)
	}
}

// TestUploadFile_RetryBackoffStopsEarlyOnCancel checks that the wait
// between whole-upload retry attempts is interrupted by context
// cancellation rather than running to completion, so a cancelled upload
// doesn't block for the rest of a (here, deliberately long) backoff.
func TestUploadFile_RetryBackoffStopsEarlyOnCancel(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 10 * time.Second })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	stores["bucket-b"].SetFailing(true)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	src := tempFileWithData(t, makeTestData(700))
	start := time.Now()
	err := fileService.UploadFile(ctx, "unittest/retry-cancel.bin", src, testParams())
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error for a context cancelled during retry backoff")
	}
	if elapsed > 2*time.Second {
		t.Errorf("UploadFile took %s to return after cancellation during a 10s backoff; the backoff wait did not stop early", elapsed)
	}
}

// newFileServiceWithStores builds a FileService over a fresh RoundRobinPlacer
// registering exactly the given stores, sharing metadataRepo with any other
// FileService built the same way. This lets a test upload with one set of
// registered buckets and then download/delete with a different set, while
// still reading the same stored metadata item: placement must be derived
// from meta.Buckets, not from whatever the live BucketRegistry happens
// to have registered right now.
func newFileServiceWithStores(t *testing.T, metadataRepo MetadataRepository, stores map[string]*memstore.Store) *FileService {
	t.Helper()
	registry := placement.NewBucketRegistry()
	for name, store := range stores {
		if err := registry.RegisterBucket(name, store); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	return NewFileService(registry, metadataRepo, placement.RoundRobinStrategy)
}

// TestUploadFile_WarnsWhenBucketLossWouldLoseObject covers S6: with 2
// buckets and a 4+2 configuration, round robin puts 3 shards in each
// bucket - more than parity_shards (2) - so losing either bucket loses
// the object. Upload must log one warning naming the shard/bucket
// counts and still succeed.
func TestUploadFile_WarnsWhenBucketLossWouldLoseObject(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()
	key := "unittest/bucket-loss-warning.bin"

	msgs := warnHook(t, func() {
		if err := fileService.UploadFile(ctx, key, tempFileWithData(t, makeTestData(500)), testParams()); err != nil {
			t.Fatalf("UploadFile: %v", err)
		}
	})
	if !containsSubstring(msgs, "4+2") || !containsSubstring(msgs, "losing one bucket loses the object") {
		t.Errorf("expected a warn-level log about unrecoverable bucket loss, got: %v", msgs)
	}
}

// TestUploadFile_NoWarningWithEnoughBuckets covers S6's other half: with
// enough buckets that round robin never puts more than parity_shards in
// any one bucket, no warning is logged.
func TestUploadFile_NoWarningWithEnoughBuckets(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c", "bucket-d", "bucket-e", "bucket-f")
	ctx := context.Background()
	key := "unittest/bucket-loss-no-warning.bin"

	msgs := warnHook(t, func() {
		if err := fileService.UploadFile(ctx, key, tempFileWithData(t, makeTestData(500)), testParams()); err != nil {
			t.Fatalf("UploadFile: %v", err)
		}
	})
	if containsSubstring(msgs, "losing one bucket loses the object") {
		t.Errorf("expected no bucket-loss warning with enough buckets, got: %v", msgs)
	}
}

// TestPlacement_BucketAddedAfterUpload uploads with buckets [a b c]
// and then downloads and deletes with a Placer that additionally has bucket
// d registered. Both must still resolve placement from the upload-time
// meta.Buckets snapshot ([a b c]), not recompute (seed+shard)%4 against the
// now-4-bucket registry - which would scatter lookups onto the wrong
// buckets (including d, which was never written to).
func TestPlacement_BucketAddedAfterUpload(t *testing.T) {
	ctx := context.Background()
	storeA := memstore.New("a", "s3")
	storeB := memstore.New("b", "s3")
	storeC := memstore.New("c", "gcs")
	storeD := memstore.New("d", "s3")
	metadataRepo := newMemMetadataRepo()

	uploadSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC})

	data := makeTestData(900)
	key := "unittest/placement-bucket-added.bin"
	if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if len(meta.Buckets) != 3 {
		t.Fatalf("expected 3 recorded buckets, got %d: %+v", len(meta.Buckets), meta.Buckets)
	}

	readSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC, "d": storeD})

	var out bytes.Buffer
	if err := readSvc.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("download with bucket d added to the config: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("content mismatch downloading with an extra bucket registered")
	}
	if storeD.Len() != 0 {
		t.Errorf("bucket d was never used at upload time but has %d objects after download", storeD.Len())
	}

	if err := readSvc.DeleteFile(ctx, key); err != nil {
		t.Fatalf("DeleteFile: %v", err)
	}
	for _, store := range []*memstore.Store{storeA, storeB, storeC} {
		if store.Len() != 0 {
			t.Errorf("bucket %s should be empty after delete, has %d objects", store.GetBucketName(), store.Len())
		}
	}
	if storeD.Len() != 0 {
		t.Errorf("bucket d should never have been touched, has %d objects", storeD.Len())
	}
}

// TestPlacement_OneBucketRemoved_StillTolerable uploads with buckets
// [a b c] (4+2 shards split evenly, 2 per bucket) and then downloads with
// only [a c] registered - bucket b is gone. Losing one of three buckets
// loses exactly 2 of 6 shards, within parity_shards (2) tolerance, so the
// download must still succeed via the decoder's spare substitution.
func TestPlacement_OneBucketRemoved_StillTolerable(t *testing.T) {
	ctx := context.Background()
	storeA := memstore.New("a", "s3")
	storeB := memstore.New("b", "s3")
	storeC := memstore.New("c", "gcs")
	metadataRepo := newMemMetadataRepo()

	uploadSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC})

	data := makeTestData(900)
	key := "unittest/placement-one-bucket-gone.bin"
	if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	readSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "c": storeC})

	var out bytes.Buffer
	if err := readSvc.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("download with bucket b removed from the config (should still be tolerable): %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("content mismatch downloading with one bucket removed")
	}
}

// TestPlacement_TwoBucketsRemoved_FailsClearly uploads with buckets
// [a b c] and then downloads with only [a] registered - b and c are both
// gone, losing 4 of 6 shards, beyond parity_shards (2) tolerance. The
// download must fail, and the error must name a missing bucket rather than
// reporting an opaque stripe failure.
func TestPlacement_TwoBucketsRemoved_FailsClearly(t *testing.T) {
	ctx := context.Background()
	storeA := memstore.New("a", "s3")
	storeB := memstore.New("b", "s3")
	storeC := memstore.New("c", "gcs")
	metadataRepo := newMemMetadataRepo()

	uploadSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC})

	data := makeTestData(900)
	key := "unittest/placement-two-buckets-gone.bin"
	if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	readSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA})

	var out bytes.Buffer
	err := readSvc.DownloadFile(ctx, key, &out, nil)
	if err == nil {
		t.Fatal("expected an error downloading with 2 of 3 buckets removed, got nil")
	}
	if !strings.Contains(err.Error(), "bucket") {
		t.Errorf("expected the error to name the missing bucket, got: %v", err)
	}
}

func TestUploadFile_Overwrite(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()
	key := "unittest/overwrite.bin"
	p := testParams()

	dataA := makeTestData(600)
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, dataA), p); err != nil {
		t.Fatalf("first UploadFile: %v", err)
	}
	metaA, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata after first upload: %v", err)
	}

	dataB := makeTestData(1300)
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, dataB), p); err != nil {
		t.Fatalf("second UploadFile (overwrite): %v", err)
	}
	metaB, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata after overwrite: %v", err)
	}
	if metaB.UploadID == metaA.UploadID {
		t.Fatal("expected a new upload_id on overwrite")
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile after overwrite: %v", err)
	}
	if !bytes.Equal(out.Bytes(), dataB) {
		t.Fatal("expected the overwritten content, got something else")
	}

	// The previous upload's shards must be gone from every store.
	total := p.DataShards + p.ParityShards
	for shard := 0; shard < total; shard++ {
		oldKey := domain.ShardKey(metaA.Prefix, metaA.FileName, metaA.UploadID, shard)
		for name, store := range stores {
			if store.Has(oldKey) {
				t.Errorf("old shard %s still present in bucket %s after overwrite", oldKey, name)
			}
		}
	}
}

// TestUploadFile_OverwriteSurvivesFailedUpload checks that overwriting an
// existing key with an upload that then fails never destroys the old
// object: the old upload's shards are only deleted after the new metadata
// item has replaced the old one, and a failed upload never reaches that
// point.
func TestUploadFile_OverwriteSurvivesFailedUpload(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	key := "unittest/overwrite-failed.bin"
	p := testParams()

	dataA := makeTestData(600)
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, dataA), p); err != nil {
		t.Fatalf("first UploadFile: %v", err)
	}

	stores["bucket-b"].SetFailing(true)
	dataB := makeTestData(1300)
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, dataB), p); err == nil {
		t.Fatal("expected the overwrite upload to fail with bucket-b permanently failing")
	}
	stores["bucket-b"].SetFailing(false)

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile after a failed overwrite: %v", err)
	}
	if !bytes.Equal(out.Bytes(), dataA) {
		t.Fatal("expected the original content to still be readable after a failed overwrite")
	}
}

// warnHook captures logrus output at Warn level for the duration of fn,
// for the S6 tests: failed shard deletions (overwrite cleanup, delete,
// failed-attempt cleanup) must be visible at the default log level, not
// buried at Debug.
func warnHook(t *testing.T, fn func()) []string {
	t.Helper()
	hook := test.NewGlobal()
	defer hook.Reset()
	prevLevel := log.GetLevel()
	log.SetLevel(log.WarnLevel)
	defer log.SetLevel(prevLevel)

	fn()

	var msgs []string
	for _, e := range hook.AllEntries() {
		if e.Level == log.WarnLevel {
			msgs = append(msgs, e.Message)
		}
	}
	return msgs
}

func containsSubstring(msgs []string, substr string) bool {
	for _, m := range msgs {
		if strings.Contains(m, substr) {
			return true
		}
	}
	return false
}

// TestDeleteUploadAttemptShards_LogsUnavailableBucketAtWarn covers S6's
// failed-attempt-cleanup case: a shard that can't even be attempted
// because its bucket isn't registered must still be visible at Warn.
func TestDeleteUploadAttemptShards_LogsUnavailableBucketAtWarn(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a")

	msgs := warnHook(t, func() {
		fileService.deleteUploadAttemptShards(context.Background(), "unittest", "gone.bin", "deadbeef", 0, []string{"bucket-missing"}, 1)
	})
	if !containsSubstring(msgs, "bucket-missing") {
		t.Errorf("expected a warn-level log naming bucket-missing, got: %v", msgs)
	}
}

// TestDeleteShards_LogsUnavailableBucketAtWarn covers S6's delete case.
func TestDeleteShards_LogsUnavailableBucketAtWarn(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a")

	meta := domain.ObjectMetadata{
		Prefix: "unittest", FileName: "gone.bin",
		UploadID: "deadbeef", DataShards: 1, ParityShards: 0,
		PlacementStrategy: placement.RoundRobinStrategy,
		Buckets:           []domain.BucketRef{{BucketName: "bucket-missing", StorageType: "s3"}},
	}

	var msgs []string
	msgs = warnHook(t, func() {
		if err := fileService.deleteShards(context.Background(), meta); err == nil {
			t.Fatal("expected an error deleting shards from an unregistered bucket")
		}
	})
	if !containsSubstring(msgs, "bucket-missing") {
		t.Errorf("expected a warn-level log naming bucket-missing, got: %v", msgs)
	}
}

// TestDeleteFile_FailingBucketLogsAtWarnAndKeepsMetadata covers S6's
// delete case with an actual repository.Delete failure, and checks the
// existing guarantee that the metadata item is kept when not every
// shard could be deleted.
func TestDeleteFile_FailingBucketLogsAtWarnAndKeepsMetadata(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	key := "unittest/delete-warn.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, makeTestData(500)), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	stores["bucket-b"].SetFailing(true)

	var msgs []string
	msgs = warnHook(t, func() {
		if err := fileService.DeleteFile(ctx, key); err == nil {
			t.Fatal("expected an error deleting with one bucket failing")
		}
	})
	if !containsSubstring(msgs, "delete") {
		t.Errorf("expected a warn-level log about the failed shard delete, got: %v", msgs)
	}
	if _, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key)); err != nil {
		t.Errorf("expected metadata to be kept after a failed delete, got: %v", err)
	}
}

// TestDeletePreviousShards_LogsAtWarnOnFailure covers S6's overwrite
// cleanup case.
func TestDeletePreviousShards_LogsAtWarnOnFailure(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a")

	meta := domain.ObjectMetadata{
		Prefix: "unittest", FileName: "prev.bin",
		UploadID: "previous-upload-id", DataShards: 1, ParityShards: 0,
		PlacementStrategy: placement.RoundRobinStrategy,
		Buckets:           []domain.BucketRef{{BucketName: "bucket-missing", StorageType: "s3"}},
	}

	msgs := warnHook(t, func() {
		fileService.deletePreviousShards(context.Background(), meta)
	})
	if !containsSubstring(msgs, "cleanup of previous upload") {
		t.Errorf("expected a warn-level log about the failed overwrite cleanup, got: %v", msgs)
	}
}

func TestUploadFile_CancelledContext(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	src := tempFileWithData(t, makeTestData(500))

	done := make(chan error, 1)
	go func() {
		done <- fileService.UploadFile(ctx, "unittest/cancel.bin", src, testParams())
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error uploading with an already-cancelled context")
		}
		if !errors.Is(err, context.Canceled) {
			t.Logf("upload error (expected to wrap context.Canceled, got): %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("UploadFile did not return promptly for a cancelled context")
	}
}

// TestDownloadFile_CancelledContext checks that a cancelled caller
// context is reported as context.Canceled itself, not as an opaque
// ErrStripeUnrecoverable naming every bucket as if each one had actually
// failed on its own (see §4.11 / item 6: DownloadFile checks ctx.Err()
// after Decode fails, and formattedShardSource stops retrying once
// cancelled).
func TestDownloadFile_CancelledContext(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	key := "unittest/download-cancel.bin"
	src := tempFileWithData(t, makeTestData(500))
	if err := fileService.UploadFile(ctx, key, src, testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() {
		var out bytes.Buffer
		done <- fileService.DownloadFile(cancelledCtx, key, &out, nil)
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error downloading with an already-cancelled context")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected the error to wrap context.Canceled, got: %v", err)
		}
		if errors.Is(err, zerrors.ErrStripeUnrecoverable) {
			t.Errorf("expected context.Canceled, not ErrStripeUnrecoverable, got: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("DownloadFile did not return promptly for a cancelled context")
	}
}

// TestFailureNotes_CapsPerBucket checks that failureNotes keeps at most
// maxNotesPerBucket notes for any one bucket, replacing the rest with a
// single "N more suppressed" summary line, so a badly damaged shard or a
// bucket behind several failing shards cannot blow up the final error.
func TestFailureNotes_CapsPerBucket(t *testing.T) {
	n := &failureNotes{}
	for i := 0; i < maxNotesPerBucket+5; i++ {
		n.add("bucket-a", fmt.Sprintf("bucket-a failure %d", i))
	}
	for i := 0; i < 2; i++ {
		n.add("bucket-b", fmt.Sprintf("bucket-b failure %d", i))
	}

	var aCount, bCount int
	var suppressed bool
	for _, note := range n.list() {
		if strings.Contains(note, "bucket-a failure") {
			aCount++
		}
		if strings.Contains(note, "bucket-b failure") {
			bCount++
		}
		if strings.Contains(note, `"bucket-a"`) && strings.Contains(note, "more failures suppressed") {
			suppressed = true
		}
	}
	if aCount != maxNotesPerBucket {
		t.Errorf("bucket-a notes = %d, want %d (capped)", aCount, maxNotesPerBucket)
	}
	if bCount != 2 {
		t.Errorf("bucket-b notes = %d, want 2 (under the cap, not suppressed)", bCount)
	}
	if !suppressed {
		t.Error("expected a suppressed-count summary line naming bucket-a")
	}
}

// TestDownloadFile_CancelledContext_ShardSourcesDoNotRetry checks that a
// cancelled caller context stops formattedShardSource's one-retry-per-read
// logic (see shard_stream.go's ReadBlock), instead of every shard
// retrying a doomed read against a context that is already done.
func TestDownloadFile_CancelledContext_ShardSourcesDoNotRetry(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams()

	key := "unittest/download-cancel-no-retry.bin"
	src := tempFileWithData(t, makeTestData(500))
	if err := fileService.UploadFile(ctx, key, src, p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	var out bytes.Buffer
	if err := fileService.DownloadFile(cancelledCtx, key, &out, nil); err == nil {
		t.Fatal("expected an error downloading with an already-cancelled context")
	}

	total := p.DataShards + p.ParityShards
	openCalls := 0
	for _, store := range stores {
		openCalls += store.OpenReaderCalls()
	}
	if openCalls > total {
		t.Errorf("OpenReader was called %d times across all buckets for a %d-shard object, want at most %d (no retries after cancellation)", openCalls, total, total)
	}
}

// TestDownloadFile_UnsupportedFormatVersionRejected checks that a stored
// item carrying any format_version other than domain.FormatVersion is
// rejected with a clear error instead of being read some other way: every
// object this binary writes or accepts is version domain.FormatVersion.
func TestDownloadFile_UnsupportedFormatVersionRejected(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()

	key := "unittest/unsupported-version.bin"
	meta := domain.ObjectMetadata{Prefix: dirOf(key), FileName: baseOf(key), FormatVersion: 1}
	if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
		t.Fatalf("CreateMetadata: %v", err)
	}

	var out bytes.Buffer
	err := fileService.DownloadFile(ctx, key, &out, nil)
	if !errors.Is(err, zerrors.ErrUnsupportedFormatVersion) {
		t.Fatalf("DownloadFile on a format_version=1 item: expected ErrUnsupportedFormatVersion, got %v", err)
	}
}

// approxAttributeValueSize approximates the DynamoDB item size contributed
// by one attribute value, recursively. It is not AWS's exact billing
// formula, but it scales the same way: string/number encodings scale with
// their own length, not with any numeric value they represent.
func approxAttributeValueSize(av types.AttributeValue) int {
	switch v := av.(type) {
	case *types.AttributeValueMemberS:
		return len(v.Value)
	case *types.AttributeValueMemberN:
		return len(v.Value)
	case *types.AttributeValueMemberBOOL:
		return 1
	case *types.AttributeValueMemberNULL:
		return 1
	case *types.AttributeValueMemberL:
		size := 0
		for _, e := range v.Value {
			size += approxAttributeValueSize(e) + 1
		}
		return size
	case *types.AttributeValueMemberM:
		size := 0
		for k, e := range v.Value {
			size += len(k) + approxAttributeValueSize(e) + 1
		}
		return size
	default:
		return 0
	}
}

func approxItemSize(item map[string]types.AttributeValue) int {
	size := 0
	for k, v := range item {
		size += len(k) + approxAttributeValueSize(v)
	}
	return size
}

func TestObjectMetadata_ItemSizeIndependentOfObjectSize(t *testing.T) {
	base := domain.ObjectMetadata{
		Prefix:        "data",
		FileName:      "big.bin",
		FormatVersion: domain.FormatVersion,
		UploadID:      "0123456789abcdef0123456789abcdef",
		FileSHA256:    fmt.Sprintf("%064x", 0), // 64 hex chars, like a real sha256
		DataShards:    4,
		ParityShards:  2,
		BlockSize:     1 << 20,
		Buckets: []domain.BucketRef{
			{StorageType: "s3", BucketName: "primary"},
			{StorageType: "gcs", BucketName: "secondary"},
		},
	}

	small := base
	small.OriginalSize = 1 << 20 // 1 MiB

	large := base
	large.OriginalSize = 100 * (1 << 30) // 100 GiB

	smallItem, err := attributevalue.MarshalMap(small)
	if err != nil {
		t.Fatalf("MarshalMap (small): %v", err)
	}
	largeItem, err := attributevalue.MarshalMap(large)
	if err != nil {
		t.Fatalf("MarshalMap (large): %v", err)
	}

	smallSize := approxItemSize(smallItem)
	largeSize := approxItemSize(largeItem)

	t.Logf("approx item size: 1 MiB object = %d bytes, 100 GiB object = %d bytes", smallSize, largeSize)

	diff := largeSize - smallSize
	if diff < 0 {
		diff = -diff
	}
	// OriginalSize grows from 7 digits to 12 digits: a handful of bytes,
	// nowhere near proportional to the 100,000x difference in object size.
	if diff > 16 {
		t.Errorf("item size differs by %d bytes between a 1 MiB and a 100 GiB object; want it roughly constant", diff)
	}
	if smallSize > 1000 {
		t.Errorf("approx item size %d bytes is larger than expected for fixed-size metadata", smallSize)
	}

	// Sanity check the digit-count assumption the test above relies on.
	if got, want := len(strconv.FormatInt(small.OriginalSize, 10)), 7; got != want {
		t.Fatalf("expected a 7-digit OriginalSize for the small case, got %d digits", got)
	}
}

// TestUploadFile_RootLevelKey_ListableAtRootPrefix covers S8: a key
// with no directory component ("zs://file") must round trip, and be
// found by ListFiles(ctx, domain.RootPrefix) - what cmd's listCmd
// queries for "list zs://", since DynamoDB's prefix hash key can never
// be stored as "". It must not use backslashes or any other
// filepath-ism either, which path.Dir/path.Base (vs. the OS-specific
// filepath package) already guarantees.
func TestUploadFile_RootLevelKey_ListableAtRootPrefix(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(500)
	key := "root-level.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch")
	}

	metas, err := fileService.ListFiles(ctx, domain.RootPrefix)
	if err != nil {
		t.Fatalf("ListFiles: %v", err)
	}
	var found bool
	for _, m := range metas {
		if m.Prefix == domain.RootPrefix && m.FileName == key {
			found = true
		}
	}
	if !found {
		t.Errorf("expected %q to be listed at the root prefix, got metadata: %+v", key, metas)
	}

	if err := fileService.DeleteFile(ctx, key); err != nil {
		t.Fatalf("DeleteFile: %v", err)
	}
}

// TestUploadFile_RejectsBadKeys covers C4: a key that would make
// domain.SplitKey produce a nonsensical fileName ("", "/", "a/..",
// which all end up with a base of ".", ".." or "/") must be rejected
// with a clear error naming the key, rather than silently uploaded
// under that base. "a//b" is left alone: it is a valid alias for "a/b",
// not an invalid key.
func TestUploadFile_RejectsBadKeys(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()

	for _, key := range []string{"", "/", "a/..", "."} {
		t.Run(key, func(t *testing.T) {
			src := tempFileWithData(t, makeTestData(200))
			err := fileService.UploadFile(ctx, key, src, testParams())
			if !errors.Is(err, zerrors.ErrInvalidObjectKey) {
				t.Fatalf("UploadFile(%q): got %v, want ErrInvalidObjectKey", key, err)
			}
		})
	}

	// "a//b" aliases the clean key "a/b" and must succeed, storing the
	// object exactly as "a/b" would.
	data := makeTestData(300)
	src := tempFileWithData(t, data)
	if err := fileService.UploadFile(ctx, "a//b", src, testParams()); err != nil {
		t.Fatalf("UploadFile(%q): unexpected error: %v", "a//b", err)
	}
	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, "a/b", &out, nil); err != nil {
		t.Fatalf("DownloadFile(%q): %v", "a/b", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch: \"a//b\" did not alias \"a/b\"")
	}
}

func TestUploadFile_RejectsEmptyFile(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()
	src := tempFileWithData(t, nil)
	err := fileService.UploadFile(ctx, "unittest/empty.bin", src, testParams())
	if !errors.Is(err, zerrors.ErrEmptyFile) {
		t.Fatalf("expected ErrEmptyFile, got %v", err)
	}
}

// TestUploadFile_RejectsNonRegularInput checks that a pipe (standing in
// for /dev/stdin) is rejected with a clear error before any upload work,
// rather than being treated as an empty file (Stat().Size() is 0 for a
// pipe too).
func TestUploadFile_RejectsNonRegularInput(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer r.Close()
	defer w.Close()

	err = fileService.UploadFile(ctx, "unittest/pipe.bin", r, testParams())
	if !errors.Is(err, zerrors.ErrNotRegularFile) {
		t.Fatalf("expected ErrNotRegularFile, got %v", err)
	}
}

// TestUploadFile_ShardBoundsRejected covers item 10 / §4.5 on the upload
// path: data_shards, parity_shards and their sum are each stored in one
// header byte (0..255, so a total above 256 shards would alias two
// different shards onto the same stored index), and block size in four
// bytes - UploadFile must reject anything that wouldn't fit, before any
// upload work.
func TestUploadFile_ShardBoundsRejected(t *testing.T) {
	cases := []struct {
		name         string
		dataShards   int
		parityShards int
		blockSize    int64
	}{
		{"data shards over 255", 256, 1, 16},
		{"parity shards over 255", 1, 256, 16},
		{"sum over 256 though each alone is under 255", 200, 100, 16},
		{"block size over math.MaxUint32", 4, 2, int64(math.MaxUint32) + 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
			ctx := context.Background()
			src := tempFileWithData(t, makeTestData(500))

			err := fileService.UploadFile(ctx, "unittest/bounds.bin", src, UploadParams{
				DataShards: c.dataShards, ParityShards: c.parityShards, BlockSize: c.blockSize,
			})
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if _, getErr := fileService.metadataRepo.GetMetadata(ctx, "unittest", "bounds.bin"); getErr == nil {
				t.Error("expected no metadata item to be written for a rejected shard configuration")
			}
		})
	}
}

// TestDownloadFile_ShardBoundsRejected covers item 10 / §4.5 on the
// download path: the same bounds are checked against stored metadata
// before building the decoder, so a corrupt or hand-edited item can't
// force an oversized allocation in striping.NewDecoder or
// reedsolomon.New.
func TestDownloadFile_ShardBoundsRejected(t *testing.T) {
	cases := []struct {
		name         string
		dataShards   int
		parityShards int
		blockSize    int64
	}{
		{"data shards over 255", 256, 1, 16},
		{"parity shards over 255", 1, 256, 16},
		{"sum over 256 though each alone is under 255", 200, 100, 16},
		{"block size over math.MaxUint32", 4, 2, int64(math.MaxUint32) + 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
			ctx := context.Background()
			key := "unittest/bad-meta.bin"
			meta := domain.ObjectMetadata{
				Prefix: dirOf(key), FileName: baseOf(key), FormatVersion: domain.FormatVersion,
				DataShards: c.dataShards, ParityShards: c.parityShards, BlockSize: c.blockSize,
				PlacementStrategy: placement.RoundRobinStrategy,
			}
			if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
				t.Fatalf("CreateMetadata: %v", err)
			}

			var out bytes.Buffer
			err := fileService.DownloadFile(ctx, key, &out, nil)
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}

func TestUploadFile_AllBucketsFailingFails(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	// Every bucket failing leaves no fallback that can ever succeed, for
	// any shard.
	for _, store := range stores {
		store.SetFailing(true)
	}

	src := tempFileWithData(t, makeTestData(500))
	err := fileService.UploadFile(ctx, "unittest/all-buckets-failing.bin", src, testParams())
	if err == nil {
		t.Fatal("expected an error with every bucket failing, got nil")
	}
}

// TestUploadFile_NoBucketsConfigured checks that an upload with zero
// registered buckets fails with a clear error instead of panicking on
// the division ComputePlacement would otherwise need to do.
func TestUploadFile_NoBucketsConfigured(t *testing.T) {
	fileService, _ := newTestFileService(t) // no buckets
	ctx := context.Background()

	src := tempFileWithData(t, makeTestData(500))
	err := fileService.UploadFile(ctx, "unittest/no-buckets.bin", src, testParams())
	if !errors.Is(err, zerrors.ErrNoBucketsConfigured) {
		t.Fatalf("expected ErrNoBucketsConfigured, got %v", err)
	}
}

// TestUploadFile_UnavailableBucketFailsNamingIt covers S5: a configured
// bucket that failed to build a repository must stop uploads outright -
// spreading shards over fewer buckets than configured silently reduces
// durability - with an error naming it.
func TestUploadFile_UnavailableBucketFailsNamingIt(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	fileService.SetUnavailableBuckets([]string{"bucket-broken"})
	ctx := context.Background()

	src := tempFileWithData(t, makeTestData(500))
	err := fileService.UploadFile(ctx, "unittest/unavailable-bucket.bin", src, testParams())
	if !errors.Is(err, zerrors.ErrBucketUnavailable) {
		t.Fatalf("expected ErrBucketUnavailable, got %v", err)
	}
	if !strings.Contains(err.Error(), "bucket-broken") {
		t.Errorf("expected the error to name bucket-broken, got: %v", err)
	}
}

// TestDownloadDeleteFile_UnaffectedByUnavailableBuckets checks the other
// half of S5: download and delete only need the buckets a given
// object's shards actually live on, so a configured-but-unavailable
// bucket recorded after upload must not block them.
func TestDownloadDeleteFile_UnaffectedByUnavailableBuckets(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(500)
	key := "unittest/unavailable-after-upload.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	fileService.SetUnavailableBuckets([]string{"bucket-broken"})

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile after a configured bucket became unavailable: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch")
	}
	if err := fileService.DeleteFile(ctx, key); err != nil {
		t.Fatalf("DeleteFile after a configured bucket became unavailable: %v", err)
	}
}

// TestUploadDownload_StrategyStoredAndMismatchRejected checks that
// round_robin is stored on upload, and that an empty or unknown stored
// strategy name is rejected by both download and delete with a clear
// error.
func TestUploadDownload_StrategyStoredAndMismatchRejected(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()

	key := "unittest/strategy-stored.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, makeTestData(500)), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if meta.PlacementStrategy != placement.RoundRobinStrategy {
		t.Fatalf("expected stored strategy %q, got %q", placement.RoundRobinStrategy, meta.PlacementStrategy)
	}

	for i, bad := range []string{"", "no-such-strategy"} {
		badKey := fmt.Sprintf("unittest/bad-strategy-%d.bin", i)
		if err := fileService.UploadFile(ctx, badKey, tempFileWithData(t, makeTestData(500)), testParams()); err != nil {
			t.Fatalf("UploadFile: %v", err)
		}
		m, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(badKey), baseOf(badKey))
		if err != nil {
			t.Fatalf("GetMetadata: %v", err)
		}
		m.PlacementStrategy = bad
		if _, err := fileService.metadataRepo.CreateMetadata(ctx, m); err != nil {
			t.Fatalf("CreateMetadata: %v", err)
		}

		var out bytes.Buffer
		if err := fileService.DownloadFile(ctx, badKey, &out, nil); !errors.Is(err, zerrors.ErrUnknownPlacementStrategy) {
			t.Errorf("DownloadFile with stored strategy %q: expected ErrUnknownPlacementStrategy, got %v", bad, err)
		}
		if err := fileService.DeleteFile(ctx, badKey); !errors.Is(err, zerrors.ErrUnknownPlacementStrategy) {
			t.Errorf("DeleteFile with stored strategy %q: expected ErrUnknownPlacementStrategy, got %v", bad, err)
		}
		if _, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(badKey), baseOf(badKey)); err != nil {
			t.Errorf("DeleteFile with an unknown strategy should leave the metadata in place, but GetMetadata failed: %v", err)
		}
	}
}

// TestUploadDownload_DownloadIgnoresConfiguredStrategy uploads with
// strategyName "round_robin" and then downloads via a FileService
// constructed with a different (unknown) configured strategyName:
// resolveStrategy only ever consults meta.PlacementStrategy (the value
// stored on the object), never s.strategyName (which UploadFile uses
// only when writing new metadata), so the download must still succeed.
func TestUploadDownload_DownloadIgnoresConfiguredStrategy(t *testing.T) {
	registry := placement.NewBucketRegistry()
	for _, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
		if err := registry.RegisterBucket(name, memstore.New(name, "s3")); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	metadataRepo := newMemMetadataRepo()
	uploadSvc := NewFileService(registry, metadataRepo, placement.RoundRobinStrategy)

	ctx := context.Background()
	data := makeTestData(900)
	key := "unittest/mixed-strategy.bin"
	if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	meta, err := metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if meta.PlacementStrategy != placement.RoundRobinStrategy {
		t.Fatalf("expected stored strategy %q, got %q", placement.RoundRobinStrategy, meta.PlacementStrategy)
	}

	downloadSvc := NewFileService(registry, metadataRepo, "not-the-stored-strategy")
	var out bytes.Buffer
	if err := downloadSvc.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with a differently-configured (even invalid) strategy name: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("content mismatch downloading with a different configured strategy")
	}
}

// TestObjectKeyRepeatedSlashAliasRoundTrip covers the "Repeated slash
// alias" scenario: 300 bytes uploaded under "a//b" must be downloadable
// under "a/b", with both keys identifying the same metadata record.
func TestObjectKeyRepeatedSlashAliasRoundTrip(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()

	data := makeTestData(300)
	if err := fileService.UploadFile(ctx, "a//b", tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile(%q): %v", "a//b", err)
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, "a/b", &out, nil); err != nil {
		t.Fatalf("DownloadFile(%q): %v", "a/b", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch: \"a//b\" did not alias \"a/b\"")
	}

	metaSlash, err := fileService.metadataRepo.GetMetadata(ctx, dirOf("a/b"), baseOf("a/b"))
	if err != nil {
		t.Fatalf("GetMetadata(%q): %v", "a/b", err)
	}
	if metaSlash.Prefix != "a" || metaSlash.FileName != "b" {
		t.Errorf("stored record = (%q, %q), want (\"a\", \"b\")", metaSlash.Prefix, metaSlash.FileName)
	}
}

// TestObjectKeyDotEndingAliasesShareLifecycle covers the "Dot-ending
// aliases use the cleaned object" scenario: an object uploaded under
// "a/." or "a/b/.." is stored as prefix "." and filename "a", can be
// downloaded, overwritten and deleted through "a", and appears in the
// root listing - without ever creating a filename "." or "..".
func TestObjectKeyDotEndingAliasesShareLifecycle(t *testing.T) {
	for _, alias := range []string{"a/.", "a/b/.."} {
		t.Run(alias, func(t *testing.T) {
			fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
			ctx := context.Background()

			data := makeTestData(300)
			if err := fileService.UploadFile(ctx, alias, tempFileWithData(t, data), testParams()); err != nil {
				t.Fatalf("UploadFile(%q): %v", alias, err)
			}

			meta, err := fileService.metadataRepo.GetMetadata(ctx, domain.RootPrefix, "a")
			if err != nil {
				t.Fatalf("GetMetadata(%q, \"a\"): %v", domain.RootPrefix, err)
			}
			if meta.Prefix != domain.RootPrefix || meta.FileName != "a" {
				t.Fatalf("stored record = (%q, %q), want (%q, \"a\")", meta.Prefix, meta.FileName, domain.RootPrefix)
			}

			// Downloadable through "a".
			var out bytes.Buffer
			if err := fileService.DownloadFile(ctx, "a", &out, nil); err != nil {
				t.Fatalf("DownloadFile(\"a\") after uploading %q: %v", alias, err)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatal("round trip mismatch downloading through \"a\"")
			}

			// Overwritable through "a".
			data2 := makeTestData(400)
			if err := fileService.UploadFile(ctx, "a", tempFileWithData(t, data2), testParams()); err != nil {
				t.Fatalf("overwrite UploadFile(\"a\"): %v", err)
			}
			out.Reset()
			if err := fileService.DownloadFile(ctx, "a", &out, nil); err != nil {
				t.Fatalf("DownloadFile(\"a\") after overwrite: %v", err)
			}
			if !bytes.Equal(out.Bytes(), data2) {
				t.Fatal("round trip mismatch after overwriting through \"a\"")
			}

			// Listed at the root prefix as "a", never "." or "..".
			metas, err := fileService.ListFiles(ctx, domain.RootPrefix)
			if err != nil {
				t.Fatalf("ListFiles: %v", err)
			}
			var found bool
			for _, m := range metas {
				if m.FileName == "." || m.FileName == ".." {
					t.Fatalf("listing contains a filename %q, which must never be created", m.FileName)
				}
				if m.Prefix == domain.RootPrefix && m.FileName == "a" {
					found = true
				}
			}
			if !found {
				t.Errorf("expected \"a\" to be listed at the root prefix, got: %+v", metas)
			}

			// Deletable through the alias.
			if err := fileService.DeleteFile(ctx, alias); err != nil {
				t.Fatalf("DeleteFile(%q): %v", alias, err)
			}
			if _, err := fileService.metadataRepo.GetMetadata(ctx, domain.RootPrefix, "a"); err == nil {
				t.Error("expected metadata to be gone after deleting through the alias")
			}
		})
	}
}

// TestUploadRejectsInvalidNormalizedKeysBeforeIO covers the "Invalid
// upload keys" scenario directly against FileService.UploadFile: every
// key whose normalized basename is ".", ".." or "/" must be rejected
// with ErrInvalidObjectKey naming the original input, before any
// metadata lookup or shard transfer.
func TestUploadRejectsInvalidNormalizedKeysBeforeIO(t *testing.T) {
	fileService, _ := newTestFileService(t, "bucket-a", "bucket-b")
	ctx := context.Background()

	for _, key := range []string{"", "/", "a/..", ".", ".."} {
		t.Run(key, func(t *testing.T) {
			src := tempFileWithData(t, makeTestData(200))
			err := fileService.UploadFile(ctx, key, src, testParams())
			if !errors.Is(err, zerrors.ErrInvalidObjectKey) {
				t.Fatalf("UploadFile(%q): got %v, want ErrInvalidObjectKey", key, err)
			}
			if !strings.Contains(err.Error(), key) {
				t.Errorf("UploadFile(%q): error %q does not name the original input", key, err)
			}
		})
	}
}

// blockUntilCanceledRepo stands in for a repository Upload stuck in a
// body stall: it blocks until ctx is done and returns ctx.Err(),
// without ever actually reading rd. calls counts every Upload
// invocation, so a test can confirm the caller's cancellation stopped
// the whole-upload retry loop instead of starting a second attempt.
type blockUntilCanceledRepo struct {
	*memstore.Store
	calls int32
}

func (r *blockUntilCanceledRepo) Upload(ctx context.Context, key string, rd io.Reader) (string, error) {
	atomic.AddInt32(&r.calls, 1)
	<-ctx.Done()
	return "", ctx.Err()
}

// TestUploadBodyStallCallerCancellationStopsRetries covers "Caller
// cancellation wins": if the caller cancels while a repository Upload
// is blocked (standing in for a body stall still short of its own
// inactivity deadline), UploadFile must return the caller's context
// error promptly, with no second (retry) attempt.
func TestUploadBodyStallCallerCancellationStopsRetries(t *testing.T) {
	registry := placement.NewBucketRegistry()
	blocking := &blockUntilCanceledRepo{Store: memstore.New("bucket-a", "s3")}
	if err := registry.RegisterBucket("bucket-a", blocking); err != nil {
		t.Fatalf("register bucket-a: %v", err)
	}
	fileService := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	src := tempFileWithData(t, makeTestData(700))
	start := time.Now()
	err := fileService.UploadFile(ctx, "unittest/stall-cancel.bin", src, UploadParams{DataShards: 1, ParityShards: 1, BlockSize: 16})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error for a context cancelled during an in-flight attempt")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected the error to wrap context.Canceled, got: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("UploadFile took %s to return after cancellation; want a prompt return with no retry", elapsed)
	}
	// At most one whole-upload attempt's worth of shard calls (1 data +
	// 1 parity, both routed to the only registered bucket): a retried
	// attempt would call Upload again for a new upload_id's shards,
	// pushing this past 2.
	if calls := atomic.LoadInt32(&blocking.calls); calls < 1 || calls > 2 {
		t.Errorf("repository Upload called %d times, want 1 or 2 (one attempt's shards, no retry after caller cancellation)", calls)
	}
}

// failingGetMetadataRepo wraps a *memMetadataRepo, always failing
// GetMetadata with a fixed error - standing in for a transient
// repository error on the prior-metadata lookup, as opposed to
// ErrMetadataNotFound.
type failingGetMetadataRepo struct {
	*memMetadataRepo
	err error
}

func (r *failingGetMetadataRepo) GetMetadata(_ context.Context, _, _ string) (domain.ObjectMetadata, error) {
	return domain.ObjectMetadata{}, r.err
}

// TestUploadPriorMetadataReadFailureStopsTransfer covers "Existing-
// metadata read failure": a transient error looking up the
// destination's previous metadata must abort the upload with a
// wrapped "check existing metadata" error before any shard is
// created, rather than treating the failure as "no previous object"
// and skipping overwrite cleanup.
func TestUploadPriorMetadataReadFailureStopsTransfer(t *testing.T) {
	registry := placement.NewBucketRegistry()
	store := memstore.New("bucket-a", "s3")
	if err := registry.RegisterBucket("bucket-a", store); err != nil {
		t.Fatalf("register bucket-a: %v", err)
	}
	failing := &failingGetMetadataRepo{memMetadataRepo: newMemMetadataRepo(), err: fmt.Errorf("transient read error")}
	fileService := NewFileService(registry, failing, placement.RoundRobinStrategy)

	src := tempFileWithData(t, makeTestData(500))
	err := fileService.UploadFile(context.Background(), "unittest/prior-read-fail.bin", src, testParams())
	if err == nil {
		t.Fatal("expected an error when the prior-metadata lookup fails")
	}
	if !strings.Contains(err.Error(), "check existing metadata") {
		t.Errorf("expected the error to wrap \"check existing metadata\", got: %v", err)
	}
	if store.Len() != 0 {
		t.Errorf("bucket-a has %d objects, want 0 (no shard should have been created)", store.Len())
	}
}
