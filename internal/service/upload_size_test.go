package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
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

// assertEveryShardReceivesFramedSize uploads a size-byte file with
// params p and checks every data and parity shard's Upload call
// received options.Size equal to the exact framed byte count
// shardobjectformat.ObjectSize derives for that shard's header.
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

	total := p.DataShards + p.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)
	for shard := 0; shard < total; shard++ {
		bucketName, err := fileService.shardBucket(meta, seed, shard)
		if err != nil {
			t.Fatalf("shardBucket: %v", err)
		}
		shardKey := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
		header := shardHeader(meta.DataShards, meta.ParityShards, shard, uint32(meta.BlockSize), meta.UploadID, meta.OriginalSize)
		wantSize, err := shardobjectformat.ObjectSize(header)
		if err != nil {
			t.Fatalf("ObjectSize: %v", err)
		}
		got, ok := stores[bucketName].sizeFor(shardKey)
		if !ok {
			t.Fatalf("shard %d: no recorded Upload call for key %s", shard, shardKey)
		}
		if got == nil || *got != wantSize {
			t.Errorf("shard %d: options.Size = %v, want %d", shard, got, wantSize)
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

// TestUploadSizeSurvivesRetries covers "Size is consistent across
// retries": a tiny file's first attempt fails transiently (one bucket
// briefly unavailable) and a later attempt succeeds. Every Upload call
// recorded across both attempts - the failed first attempt's and the
// successful retry's, each under its own fresh upload_id - must carry
// exactly the same framed length, since the source file's content and
// coding shape never change between attempts.
func TestUploadSizeSurvivesRetries(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 20 * time.Millisecond })
	fileService, stores := newSizeRecordingFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	stores["bucket-b"].SetFailing(true)
	go func() {
		time.Sleep(5 * time.Millisecond)
		stores["bucket-b"].SetFailing(false)
	}()

	p := testParams()
	data := makeTestData(700)
	key := "unittest/size-survives-retries.bin"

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
	seen := 0
	for _, store := range stores {
		store.mu.Lock()
		for key, size := range store.sizes {
			seen++
			if size == nil || *size != wantSize {
				t.Errorf("key %s: recorded options.Size = %v, want %d", key, size, wantSize)
			}
		}
		store.mu.Unlock()
	}
	// The successful (second) attempt alone writes `total` distinct
	// shard keys, under its own fresh upload_id - so this holds
	// regardless of how many of the failed first attempt's calls
	// happened to be recorded before it was cancelled.
	if seen < total {
		t.Errorf("recorded %d Upload calls across both attempts, want at least %d", seen, total)
	}
}
