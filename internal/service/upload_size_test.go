package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
	"github.com/zzenonn/zstore/internal/shardobjectformat"
)

// sizeRecordingRepo wraps a *memstore.Store, additionally recording the
// options.Size every Upload call received, keyed by shard key - so a
// test can assert the service forwards the exact framed length it
// computed to every data and parity shard, on every attempt.
type sizeRecordingRepo struct {
	*memstore.Store
	mu    sync.Mutex
	sizes map[string]*int64
}

func newSizeRecordingRepo(bucketName, storageType string) *sizeRecordingRepo {
	return &sizeRecordingRepo{
		Store: memstore.New(bucketName, storageType),
		sizes: make(map[string]*int64),
	}
}

func (r *sizeRecordingRepo) Upload(ctx context.Context, key string, rd io.Reader, options objectstore.UploadOptions) (string, error) {
	r.mu.Lock()
	r.sizes[key] = options.Size
	r.mu.Unlock()
	return r.Store.Upload(ctx, key, rd, options)
}

func (r *sizeRecordingRepo) sizeFor(key string) (*int64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sizes[key]
	return s, ok
}

// newSizeRecordingFileService builds a FileService backed by named
// sizeRecordingRepo stores, mirroring newTestFileService but with
// repositories that record every Upload call's options.Size.
func newSizeRecordingFileService(t *testing.T, bucketNames ...string) (*FileService, map[string]*sizeRecordingRepo) {
	t.Helper()
	registry := placement.NewBucketRegistry()
	stores := make(map[string]*sizeRecordingRepo, len(bucketNames))
	for i, name := range bucketNames {
		storageType := "s3"
		if i%2 == 1 {
			storageType = "gcs"
		}
		store := newSizeRecordingRepo(name, storageType)
		stores[name] = store
		if err := registry.RegisterBucket(name, store); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	return NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy), stores
}

// independentFramedSize computes 36 + ceil(L/(k*B))*(4+B) directly,
// without calling shardobjectformat.ObjectSize or any other production
// arithmetic - an oracle independent of the function under test, so a
// bug inside ObjectSize itself (which framedShardSize calls) cannot
// hide by producing the same wrong answer both places.
func independentFramedSize(length int64, dataShards, blockSize int) int64 {
	stripeBytes := int64(dataShards) * int64(blockSize)
	stripes := length / stripeBytes
	if length%stripeBytes != 0 {
		stripes++
	}
	return 36 + stripes*(int64(blockSize)+4)
}

// assertEveryShardReceivesFramedSize uploads a size-byte file with
// params p and checks every data and parity shard's Upload call
// received options.Size equal to both (a) the exact number of bytes
// the fake repository actually read for that shard - the ground
// truth, immune to a bug in the production sizing function itself -
// and (b) 36 + ceil(L/(k*B))*(4+B) computed independently in this test.
func assertEveryShardReceivesFramedSize(t *testing.T, p UploadParams, size int) {
	t.Helper()
	fileService, stores := newSizeRecordingFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(size)
	key := fmt.Sprintf("unittest/size-%d.bin", size)
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	wantSize := independentFramedSize(int64(size), p.DataShards, int(p.BlockSize))

	total := p.DataShards + p.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)
	for shard := 0; shard < total; shard++ {
		bucketName, err := fileService.shardBucket(meta, seed, shard)
		if err != nil {
			t.Fatalf("shardBucket: %v", err)
		}
		shardKey := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)

		got, ok := stores[bucketName].sizeFor(shardKey)
		if !ok {
			t.Fatalf("shard %d: no recorded Upload call for key %s", shard, shardKey)
		}
		if got == nil {
			t.Fatalf("shard %d: options.Size was nil, want a known size", shard)
		}

		stored, ok := stores[bucketName].Get(shardKey)
		if !ok {
			t.Fatalf("shard %d: no bytes were ever stored for key %s", shard, shardKey)
		}
		if *got != int64(len(stored)) {
			t.Errorf("shard %d: forwarded options.Size = %d, but the repository actually received %d bytes for that shard", shard, *got, len(stored))
		}
		if *got != wantSize {
			t.Errorf("shard %d: forwarded options.Size = %d, want %d (independent formula)", shard, *got, wantSize)
		}
	}
}

// TestUploadPassesEncodedSizeToRepository covers "Every data and parity
// shard carries its framed size": every shard's Upload call must
// receive options.Size equal to the exact framed byte count
// shardobjectformat.ObjectSize derives for that coding shape and
// original length, including the header, frame checksums and final
// padding - for every data and parity shard, regardless of provider.
func TestUploadPassesEncodedSizeToRepository(t *testing.T) {
	t.Run("4+2, 16-byte blocks", func(t *testing.T) {
		p := UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 16}
		for _, size := range []int{1, 63, 64, 65, 191, 192, 199} {
			size := size
			t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
				assertEveryShardReceivesFramedSize(t, p, size)
			})
		}
	})

	// A second coding shape, so the test does not depend on 4+2 being
	// the only shape the service can propagate a framed size for.
	t.Run("3+1, 8-byte blocks", func(t *testing.T) {
		p := UploadParams{DataShards: 3, ParityShards: 1, BlockSize: 8}
		for _, size := range []int{1, 23, 24, 25} {
			size := size
			t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
				assertEveryShardReceivesFramedSize(t, p, size)
			})
		}
	})
}

// TestUploadRejectsUnrepresentableShardSize covers "Framed length
// cannot be represented": framedShardSize takes the original length as
// a plain int64 argument, independent of any real file stat - so an
// overflowing framed size is exercised with synthetic metadata alone,
// never a large or sparse file. The returned error must be exactly
// shardobjectformat.ObjectSize's own ErrBadShardHeader, unwrapped: the
// service must not reword or re-derive the arithmetic itself (see
// TestFormatSizeArithmeticRejectsOverflow in internal/shardobjectformat
// for the format layer's own coverage of that arithmetic). Because
// framedShardSize is a pure computation of its four arguments with no
// I/O, and UploadFile (see its call site) invokes it before
// constructing the encoder, starting the hash goroutine, or entering
// the attempt loop, a failure here can never follow any hash worker,
// shard transfer, retry wait, or metadata publication.
func TestUploadRejectsUnrepresentableShardSize(t *testing.T) {
	// 1 data shard, block size 1: stripeCount == length exactly, so a
	// length near uint64's own range forces stripeCount*frameSize past
	// what fits back into a nonnegative int64, without any real data.
	const length = math.MaxInt64

	gotSize, gotErr := framedShardSize(1, 1, 1, length)
	if gotErr == nil {
		t.Fatalf("framedShardSize(length=%d): expected an overflow error, got size %d", length, gotSize)
	}
	if !errors.Is(gotErr, zerrors.ErrBadShardHeader) {
		t.Errorf("framedShardSize(length=%d): error = %v, want ErrBadShardHeader", length, gotErr)
	}

	header := shardHeader(1, 1, 0, 1, "", length)
	_, wantErr := shardobjectformat.ObjectSize(header)
	if wantErr == nil {
		t.Fatalf("test setup bug: shardobjectformat.ObjectSize did not fail for the same header")
	}
	if gotErr.Error() != wantErr.Error() {
		t.Errorf("framedShardSize reworded the underlying error: got %q, want %q", gotErr, wantErr)
	}
}

// onceFailingRepo wraps a *sizeRecordingRepo, deterministically failing
// exactly the first Upload call that any instance sharing once
// observes - regardless of which shard or bucket it lands on - and
// succeeding for every other call, including the rest of that same
// attempt and the whole retry. This forces exactly one retryable
// failure without any sleep-based timing: whichever shard's goroutine
// happens to call Upload first "wins" the once.Do race, but that one
// failure is itself guaranteed, deterministically, to happen exactly
// once and during the first attempt (the retry loop never starts a
// second attempt until the first one has already finished failing).
// The failing call's size is still recorded, so every attempt's exact
// size - including the one that fails - can be checked.
type onceFailingRepo struct {
	*sizeRecordingRepo
	once *sync.Once
}

func (r *onceFailingRepo) Upload(ctx context.Context, key string, rd io.Reader, options objectstore.UploadOptions) (string, error) {
	failThisCall := false
	r.once.Do(func() { failThisCall = true })
	if failThisCall {
		r.mu.Lock()
		r.sizes[key] = options.Size
		r.mu.Unlock()
		io.Copy(io.Discard, rd)
		return "", errors.New("simulated transient failure")
	}
	return r.sizeRecordingRepo.Upload(ctx, key, rd, options)
}

// resettableProgress is an UploadParams.Progress that counts bytes and,
// separately, how many times Reset was called - so a test can assert
// progress was actually reset between retry attempts instead of only
// inferring it.
type resettableProgress struct {
	mu             sync.Mutex
	written, reset int
}

func (p *resettableProgress) Write(b []byte) (int, error) {
	p.mu.Lock()
	p.written += len(b)
	p.mu.Unlock()
	return len(b), nil
}

func (p *resettableProgress) Reset() {
	p.mu.Lock()
	p.reset++
	p.mu.Unlock()
}

// uploadIDFromShardKey extracts the upload_id segment from a shard key
// of the form "<prefix>/<fileName>/<uploadID>/shard_<i>" - valid for
// any prefix/fileName pair that is itself a single path segment, as
// used by this test's own key.
func uploadIDFromShardKey(key string) string {
	parts := strings.Split(key, "/")
	return parts[len(parts)-2]
}

// TestUploadSizeSurvivesRetries covers "Size is consistent across
// retries": a tiny file's first attempt fails transiently (exactly one
// shard Upload call, deterministically, via onceFailingRepo - not a
// sleep-based toggle) and the retry succeeds. It asserts every part of
// that scenario's THEN: a retry actually happened, each attempt used
// its own fresh upload_id, progress was reset between attempts,
// cleanup of the failed attempt's shards ran before the retry, and the
// exact framed size was forwarded on every attempt, including the one
// that failed.
func TestUploadSizeSurvivesRetries(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })

	registry := placement.NewBucketRegistry()
	stores := map[string]*sizeRecordingRepo{}
	var once sync.Once
	for i, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
		storageType := "s3"
		if i%2 == 1 {
			storageType = "gcs"
		}
		base := newSizeRecordingRepo(name, storageType)
		stores[name] = base
		wrapped := &onceFailingRepo{sizeRecordingRepo: base, once: &once}
		if err := registry.RegisterBucket(name, wrapped); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	fileService := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)

	progress := &resettableProgress{}
	p := testParams()
	p.Progress = progress
	data := makeTestData(700)
	key := "unittest/size-survives-retries.bin"
	ctx := context.Background()

	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	header := shardHeader(meta.DataShards, meta.ParityShards, 0, uint32(meta.BlockSize), meta.UploadID, meta.OriginalSize)
	wantSize, err := shardobjectformat.ObjectSize(header)
	if err != nil {
		t.Fatalf("ObjectSize: %v", err)
	}
	total := p.DataShards + p.ParityShards

	// Group every recorded Upload call (successful or not, across both
	// attempts) by its embedded upload_id, checking the exact size on
	// every single one along the way.
	byUploadID := map[string][]string{}
	for _, store := range stores {
		store.mu.Lock()
		for key, size := range store.sizes {
			id := uploadIDFromShardKey(key)
			byUploadID[id] = append(byUploadID[id], key)
			if size == nil || *size != wantSize {
				t.Errorf("key %s: recorded options.Size = %v, want %d", key, size, wantSize)
			}
		}
		store.mu.Unlock()
	}

	// A retry actually happened, each attempt under its own fresh
	// upload_id: at least two distinct upload_ids were recorded, and
	// the metadata's own upload_id - the successful attempt - is one
	// of them, with exactly one recorded call per shard.
	if len(byUploadID) < 2 {
		t.Fatalf("recorded %d distinct upload_id(s) across all Upload calls, want at least 2 (a retry must have happened)", len(byUploadID))
	}
	finalKeys, ok := byUploadID[meta.UploadID]
	if !ok {
		t.Fatalf("metadata's upload_id %s was never recorded by any Upload call", meta.UploadID)
	}
	if len(finalKeys) != total {
		t.Errorf("final attempt %s recorded %d Upload call(s), want %d (one per shard)", meta.UploadID, len(finalKeys), total)
	}

	// Cleanup of the failed attempt ran before the retry: none of any
	// earlier (non-final) attempt's shard keys remain stored anywhere,
	// checked with no WaitForCleanup call - a retried attempt's
	// cleanup runs synchronously before the next attempt starts (see
	// cleanupFailedUploadNow), not in the background after UploadFile
	// has already returned.
	for id, keys := range byUploadID {
		if id == meta.UploadID {
			continue
		}
		for _, key := range keys {
			for bucketName, store := range stores {
				if store.Has(key) {
					t.Errorf("failed attempt %s's shard %s is still stored in bucket %s after a successful retry: cleanup did not run before the retry", id, key, bucketName)
				}
			}
		}
	}

	// Progress reset once per attempt (UploadFile resets at the start
	// of every attempt, including the first) - two attempts here, so
	// exactly two resets, not merely "at least one".
	if progress.reset != 2 {
		t.Errorf("progress was reset %d time(s), want exactly 2 (once per attempt)", progress.reset)
	}
}
