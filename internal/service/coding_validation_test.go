package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
)

// closeCountingReadCloser counts its own Close calls.
type closeCountingReadCloser struct {
	io.ReadCloser
	closed *int32
}

func (c *closeCountingReadCloser) Close() error {
	atomic.AddInt32(c.closed, 1)
	return c.ReadCloser.Close()
}

// closeTrackingRepo wraps a *memstore.Store, tracking every reader its
// OpenReader hands back so a test can confirm each one was closed
// exactly once.
type closeTrackingRepo struct {
	*memstore.Store
	mu     sync.Mutex
	closes []*int32
}

func (r *closeTrackingRepo) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	rc, total, err := r.Store.OpenReader(ctx, key, offset, length)
	if err != nil {
		return rc, total, err
	}
	closed := new(int32)
	r.mu.Lock()
	r.closes = append(r.closes, closed)
	r.mu.Unlock()
	return &closeCountingReadCloser{ReadCloser: rc, closed: closed}, total, nil
}

func (r *closeTrackingRepo) allClosedExactlyOnce() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.closes) == 0 {
		return false
	}
	for _, c := range r.closes {
		if atomic.LoadInt32(c) != 1 {
			return false
		}
	}
	return true
}

// validDownloadMeta returns an otherwise-valid, storable metadata
// record for key, so a test only needs to override the fields it
// cares about.
func validDownloadMeta(key string) domain.ObjectMetadata {
	prefix, fileName := domain.SplitKey(key)
	return domain.ObjectMetadata{
		Prefix: prefix, FileName: fileName, FormatVersion: domain.FormatVersion,
		DataShards: 4, ParityShards: 2, BlockSize: 16, OriginalSize: 100,
		PlacementStrategy: placement.RoundRobinStrategy,
	}
}

// TestDownloadMetadataUpperBoundsFailBeforeAllocation covers
// "Excessive metadata bounds": stored coding parameters with a data
// or parity count of 256, a total of 300, or a block size of
// 2^32 must all fail before any decoder allocation or shard open.
func TestDownloadMetadataUpperBoundsFailBeforeAllocation(t *testing.T) {
	cases := []struct {
		name                     string
		dataShards, parityShards int
		blockSize                int64
	}{
		{"data count 256", 256, 2, 16},
		{"parity count 256", 4, 256, 16},
		{"total 300", 150, 150, 16},
		{"block size 4294967296", 4, 2, 4294967296},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()
			key := "unittest/upper-bounds.bin"
			meta := validDownloadMeta(key)
			meta.DataShards, meta.ParityShards, meta.BlockSize = c.dataShards, c.parityShards, c.blockSize
			if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
				t.Fatalf("CreateMetadata: %v", err)
			}

			var out bytes.Buffer
			if err := fileService.DownloadFile(ctx, key, &out, nil); err == nil {
				t.Fatal("expected an error for out-of-bounds coding metadata")
			}
			for name, store := range stores {
				if calls := store.OpenReaderCalls(); calls != 0 {
					t.Errorf("bucket %s: OpenReader called %d times, want 0", name, calls)
				}
			}
			if out.Len() != 0 {
				t.Errorf("output has %d bytes, want 0", out.Len())
			}
		})
	}
}

// TestDownloadValidatedMetadataStillRecoversMissingBucket covers "One
// removed bucket is tolerable": a valid 4+2 object stored over three
// buckets must still download correctly with only two registered, and
// every source actually opened must be closed.
func TestDownloadValidatedMetadataStillRecoversMissingBucket(t *testing.T) {
	ctx := context.Background()
	storeA := memstore.New("a", "s3")
	storeB := memstore.New("b", "s3")
	storeC := memstore.New("c", "gcs")
	metadataRepo := newMemMetadataRepo()

	uploadSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC})
	data := makeTestData(900)
	key := "unittest/validated-missing-bucket.bin"
	if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	trackedA := &closeTrackingRepo{Store: storeA}
	trackedC := &closeTrackingRepo{Store: storeC}
	registry := placement.NewBucketRegistry()
	if err := registry.RegisterBucket("a", trackedA); err != nil {
		t.Fatalf("register a: %v", err)
	}
	if err := registry.RegisterBucket("c", trackedC); err != nil {
		t.Fatalf("register c: %v", err)
	}
	readSvc := NewFileService(registry, metadataRepo, placement.RoundRobinStrategy)

	var out bytes.Buffer
	if err := readSvc.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with bucket b removed: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("content mismatch downloading with one bucket removed")
	}
	if !trackedA.allClosedExactlyOnce() {
		t.Error("bucket a: not every opened source was closed exactly once")
	}
	if !trackedC.allClosedExactlyOnce() {
		t.Error("bucket c: not every opened source was closed exactly once")
	}
}

// TestDownloadValidatedMetadataReportsUnrecoverableBuckets covers "Two
// removed buckets": the same object with only one of three buckets
// registered must fail with missing-bucket diagnostics and still
// close every source it did open.
func TestDownloadValidatedMetadataReportsUnrecoverableBuckets(t *testing.T) {
	ctx := context.Background()
	storeA := memstore.New("a", "s3")
	storeB := memstore.New("b", "s3")
	storeC := memstore.New("c", "gcs")
	metadataRepo := newMemMetadataRepo()

	uploadSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC})
	data := makeTestData(900)
	key := "unittest/validated-unrecoverable.bin"
	if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	trackedA := &closeTrackingRepo{Store: storeA}
	registry := placement.NewBucketRegistry()
	if err := registry.RegisterBucket("a", trackedA); err != nil {
		t.Fatalf("register a: %v", err)
	}
	readSvc := NewFileService(registry, metadataRepo, placement.RoundRobinStrategy)

	var out bytes.Buffer
	err := readSvc.DownloadFile(ctx, key, &out, nil)
	if err == nil {
		t.Fatal("expected an error downloading with 2 of 3 buckets removed")
	}
	if !strings.Contains(err.Error(), "bucket") {
		t.Errorf("expected the error to name a missing bucket, got: %v", err)
	}
	if !trackedA.allClosedExactlyOnce() {
		t.Error("bucket a: not every opened source was closed exactly once")
	}
}

// TestDownloadRejectsNonpositiveAndOverflowingMetadata covers
// "Nonpositive or overflow-prone metadata": zero/negative data count,
// parity count, block size, or original size must all fail before
// any shard is opened or any output byte is written.
func TestDownloadRejectsNonpositiveAndOverflowingMetadata(t *testing.T) {
	cases := []struct {
		name string
		meta func(m *domain.ObjectMetadata)
	}{
		{"zero data shards", func(m *domain.ObjectMetadata) { m.DataShards = 0 }},
		{"negative data shards", func(m *domain.ObjectMetadata) { m.DataShards = -1 }},
		{"zero parity shards", func(m *domain.ObjectMetadata) { m.ParityShards = 0 }},
		{"negative parity shards", func(m *domain.ObjectMetadata) { m.ParityShards = -1 }},
		{"zero block size", func(m *domain.ObjectMetadata) { m.BlockSize = 0 }},
		{"negative block size", func(m *domain.ObjectMetadata) { m.BlockSize = -1 }},
		{"zero original size", func(m *domain.ObjectMetadata) { m.OriginalSize = 0 }},
		{"negative original size", func(m *domain.ObjectMetadata) { m.OriginalSize = -1 }},
		{"data shards near platform max int", func(m *domain.ObjectMetadata) { m.DataShards = math.MaxInt }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()
			key := "unittest/nonpositive.bin"
			meta := validDownloadMeta(key)
			c.meta(&meta)
			if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
				t.Fatalf("CreateMetadata: %v", err)
			}

			var out bytes.Buffer
			if err := fileService.DownloadFile(ctx, key, &out, nil); err == nil {
				t.Fatal("expected an error for nonpositive/overflowing coding metadata")
			}
			for name, store := range stores {
				if calls := store.OpenReaderCalls(); calls != 0 {
					t.Errorf("bucket %s: OpenReader called %d times, want 0", name, calls)
				}
			}
			if out.Len() != 0 {
				t.Errorf("output has %d bytes, want 0", out.Len())
			}
		})
	}
}

// TestDownloadRejectsAggregateBufferBudgetExcess covers "Representable
// but excessive buffer request": metadata whose aggregate block-
// buffer requirement exceeds 256 MiB must be rejected, naming the
// requested bytes and the limit, before the decoder is constructed or
// any shard opened.
func TestDownloadRejectsAggregateBufferBudgetExcess(t *testing.T) {
	cases := []struct {
		name                     string
		dataShards, parityShards int
		blockSize                int64
	}{
		{"128+128 shards, 2 MiB blocks", 128, 128, 2 * 1024 * 1024},
		{"1+1 shards, block size 4294967295", 1, 1, 4294967295},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()
			key := "unittest/buffer-budget-excess.bin"
			meta := validDownloadMeta(key)
			meta.DataShards, meta.ParityShards, meta.BlockSize = c.dataShards, c.parityShards, c.blockSize
			if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
				t.Fatalf("CreateMetadata: %v", err)
			}

			var out bytes.Buffer
			err := fileService.DownloadFile(ctx, key, &out, nil)
			if err == nil {
				t.Fatal("expected an error for a buffer budget that exceeds 256 MiB")
			}
			if !strings.Contains(err.Error(), "256") {
				t.Errorf("expected the error to name the 256 MiB budget, got: %v", err)
			}
			for name, store := range stores {
				if calls := store.OpenReaderCalls(); calls != 0 {
					t.Errorf("bucket %s: OpenReader called %d times, want 0", name, calls)
				}
			}
		})
	}
}

// TestDownloadBufferBudgetBoundaryAndReuse covers "Inclusive boundary
// and reconstruction reuse": the exact 256 MiB boundary must pass the
// checked preflight calculation, one block byte over it must fail,
// and a small download that reconstructs missing shards across many
// stripes must still succeed (striping.Decoder reuses its backing
// buffers across stripes rather than allocating fresh ones; see
// decoder.go).
func TestDownloadBufferBudgetBoundaryAndReuse(t *testing.T) {
	const total = 256
	const boundaryBlockSize = downloadBlockBufferBudget / total // exactly 1 MiB

	if err := validateDownloadBufferBudget(128, 128, boundaryBlockSize); err != nil {
		t.Errorf("exact 256 MiB boundary: unexpected error: %v", err)
	}
	if err := validateDownloadBufferBudget(128, 128, boundaryBlockSize+1); err == nil {
		t.Error("256 MiB + one block byte: expected an error, got nil")
	}

	// A small object reconstructed across many stripes with one
	// missing shard - exercising real reconstruction, not just the
	// preflight arithmetic above.
	ctx := context.Background()
	storeA := memstore.New("a", "s3")
	storeB := memstore.New("b", "s3")
	storeC := memstore.New("c", "gcs")
	metadataRepo := newMemMetadataRepo()
	uploadSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC})

	data := makeTestData(64 * 16 * 10) // many stripes at BlockSize=16, DataShards=4
	key := "unittest/buffer-budget-reuse.bin"
	if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), testParams()); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}

	readSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "c": storeC}) // b missing: reconstructed via parity
	var out bytes.Buffer
	if err := readSvc.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with one bucket missing across many stripes: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch reconstructing across many stripes")
	}
}

// TestDeletePreflightRetainsUnknownStrategyMetadata covers "Unknown
// stored strategy": an empty or unrecognized stored placement
// strategy must fail deletion with ErrUnknownPlacementStrategy before
// any shard is deleted, retaining the metadata.
func TestDeletePreflightRetainsUnknownStrategyMetadata(t *testing.T) {
	for _, strategy := range []string{"", "no-such-strategy"} {
		t.Run(strategy, func(t *testing.T) {
			fileService, _ := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()
			key := "unittest/unknown-strategy.bin"
			meta := validDownloadMeta(key)
			meta.PlacementStrategy = strategy
			if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
				t.Fatalf("CreateMetadata: %v", err)
			}

			if err := fileService.DeleteFile(ctx, key); !errors.Is(err, zerrors.ErrUnknownPlacementStrategy) {
				t.Fatalf("DeleteFile: err = %v, want ErrUnknownPlacementStrategy", err)
			}
			if _, err := fileService.metadataRepo.GetMetadata(ctx, meta.Prefix, meta.FileName); err != nil {
				t.Errorf("expected metadata to be retained, GetMetadata: %v", err)
			}
		})
	}
}

// TestDeleteRejectsInvalidCodingMetadataBeforeMutation covers "Invalid
// coding metadata cannot skip shard deletion": any nonpositive or
// overflowing coding field must fail deletion with a validation error
// before any shard-delete or metadata-delete call.
func TestDeleteRejectsInvalidCodingMetadataBeforeMutation(t *testing.T) {
	cases := []struct {
		name string
		meta func(m *domain.ObjectMetadata)
	}{
		{"zero data shards", func(m *domain.ObjectMetadata) { m.DataShards = 0 }},
		{"negative data shards", func(m *domain.ObjectMetadata) { m.DataShards = -1 }},
		{"zero parity shards", func(m *domain.ObjectMetadata) { m.ParityShards = 0 }},
		{"data shards above 255", func(m *domain.ObjectMetadata) { m.DataShards = 256 }},
		{"parity shards above 255", func(m *domain.ObjectMetadata) { m.ParityShards = 256 }},
		{"total above 256", func(m *domain.ObjectMetadata) { m.DataShards, m.ParityShards = 150, 150 }},
		{"zero block size", func(m *domain.ObjectMetadata) { m.BlockSize = 0 }},
		{"negative block size", func(m *domain.ObjectMetadata) { m.BlockSize = -1 }},
		{"block size above 4294967295", func(m *domain.ObjectMetadata) { m.BlockSize = 4294967296 }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()
			key := "unittest/delete-invalid-coding.bin"
			meta := validDownloadMeta(key)
			c.meta(&meta)
			if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
				t.Fatalf("CreateMetadata: %v", err)
			}

			if err := fileService.DeleteFile(ctx, key); err == nil {
				t.Fatal("expected a validation error for invalid coding metadata")
			}
			for name, store := range stores {
				if store.Len() != 0 {
					t.Errorf("bucket %s: has %d objects, want 0 (no shard delete should have been attempted)", name, store.Len())
				}
			}
			if _, err := fileService.metadataRepo.GetMetadata(ctx, meta.Prefix, meta.FileName); err != nil {
				t.Errorf("expected metadata to be retained (no metadata-delete call), GetMetadata: %v", err)
			}
		})
	}
}

// TestDeleteDoesNotApplyDownloadBufferBudget covers "Large valid
// objects remain deletable": a format-2 object whose valid coding
// fields would exceed download's 256 MiB buffer budget must still be
// fully deletable, since delete never allocates a download buffer.
func TestDeleteDoesNotApplyDownloadBufferBudget(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	key := "unittest/delete-large-valid.bin"
	meta := validDownloadMeta(key)
	// Valid per validateShardBounds, but its download buffer
	// requirement (256 shards x 2 MiB blocks = 512 MiB) exceeds the
	// 256 MiB download budget - which must not block deletion.
	meta.DataShards, meta.ParityShards, meta.BlockSize = 128, 128, 2*1024*1024
	meta.Buckets = []domain.BucketRef{
		{BucketName: "bucket-a", StorageType: "s3"},
		{BucketName: "bucket-b", StorageType: "s3"},
		{BucketName: "bucket-c", StorageType: "s3"},
	}
	if err := validateDownloadBufferBudget(meta.DataShards, meta.ParityShards, meta.BlockSize); err == nil {
		t.Fatal("test setup bug: expected this shape to exceed the download buffer budget")
	}

	total := meta.DataShards + meta.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)
	for shard := 0; shard < total; shard++ {
		store, shardKey := shardStoreAndKey(t, fileService, stores, meta, shard)
		if store == nil {
			t.Fatalf("shard %d: no store resolved (seed=%d)", shard, seed)
		}
		store.Put(shardKey, []byte("shard data"))
	}
	if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
		t.Fatalf("CreateMetadata: %v", err)
	}

	if err := fileService.DeleteFile(ctx, key); err != nil {
		t.Fatalf("DeleteFile: %v", err)
	}
	for name, store := range stores {
		if store.Len() != 0 {
			t.Errorf("bucket %s: has %d objects after delete, want 0", name, store.Len())
		}
	}
	if _, err := fileService.metadataRepo.GetMetadata(ctx, meta.Prefix, meta.FileName); err == nil {
		t.Error("expected metadata to be gone after delete")
	}
}
