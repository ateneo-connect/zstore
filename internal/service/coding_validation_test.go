package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
	"github.com/zzenonn/zstore/internal/striping"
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

// TestDownloadAcceptsLargeValidCodingShape covers "Large valid coding
// shape is accepted": metadata within the preflight bounds requesting
// 128 data plus 128 parity shards with 2 MiB blocks (512 MiB of block
// buffers) must pass preflight and reach decoder construction with no
// --memory-limit set, since download imposes no fixed cap on that
// memory. It drives DownloadFile itself - not a re-implementation of
// its preflight checks - but intercepts decoder construction (see
// newDecoder) with a recorder that returns a sentinel error instead of
// building a real *striping.Decoder, so the test never allocates the
// 512 MiB of block buffers a real one would hold. DownloadFile
// returning the sentinel shows every preflight check above it passed
// and construction was attempted with this shape; no shard is ever
// opened, since construction fails before that.
func TestDownloadAcceptsLargeValidCodingShape(t *testing.T) {
	const dataShards, parityShards = 128, 128
	const blockSize = 2 * 1024 * 1024 // 512 MiB of block buffers in total.

	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	key := "unittest/large-valid-shape.bin"
	meta := validDownloadMeta(key)
	meta.DataShards, meta.ParityShards, meta.BlockSize = dataShards, parityShards, blockSize
	if _, err := fileService.metadataRepo.CreateMetadata(ctx, meta); err != nil {
		t.Fatalf("CreateMetadata: %v", err)
	}

	sentinel := errors.New("decoder construction reached with no fixed memory cap")
	var gotData, gotParity, gotBlockSize, calls int
	orig := newDecoder
	newDecoder = func(data, parity, blockSize int) (*striping.Decoder, error) {
		calls++
		gotData, gotParity, gotBlockSize = data, parity, blockSize
		return nil, sentinel
	}
	t.Cleanup(func() { newDecoder = orig })

	err := fileService.DownloadFile(ctx, key, io.Discard, nil)
	if !errors.Is(err, sentinel) {
		t.Fatalf("DownloadFile: err = %v, want the decoder-construction sentinel", err)
	}
	if calls != 1 {
		t.Fatalf("newDecoder called %d times, want exactly 1", calls)
	}
	if gotData != dataShards || gotParity != parityShards || gotBlockSize != blockSize {
		t.Errorf("newDecoder(%d, %d, %d), want (%d, %d, %d)", gotData, gotParity, gotBlockSize, dataShards, parityShards, blockSize)
	}

	for name, store := range stores {
		if n := store.OpenReaderCalls(); n != 0 {
			t.Errorf("bucket %s: OpenReader called %d times, want 0", name, n)
		}
	}
}

// TestDownloadReconstructionReusesBuffers covers "Reconstruction
// reuses buffers": striping.Decoder.Decode must reuse its per-stripe
// backing buffers across stripes (see decoder.go) rather than
// allocate a fresh block-sized copy per stripe. A decoder that
// allocated per stripe would make total allocation scale with the
// stripe count; one that reuses its buffers allocates them once, so
// running 10 times as many stripes costs far less than 10 times the
// bytes allocated. dest is io.Discard, not a buffer that itself grows
// with the output, so the measurement isolates the decoder's own
// allocation rather than the sink's.
func TestDownloadReconstructionReusesBuffers(t *testing.T) {
	ctx := context.Background()
	// blockSize is large enough that the backing buffers it sizes
	// dominate total allocation, so a per-stripe allocation shows up
	// clearly against the small, roughly stripe-count-independent
	// overhead of reedsolomon's own per-call bookkeeping - while n and
	// 10n stay small enough to keep this test's data (blockSize *
	// dataShards * 10n, here 25 MiB) well within local test-data
	// limits even under -race.
	const blockSize = 64 * 1024
	const dataShards = 4

	measureAlloc := func(t *testing.T, stripes int) uint64 {
		storeA := memstore.New("a", "s3")
		storeB := memstore.New("b", "s3")
		storeC := memstore.New("c", "gcs")
		metadataRepo := newMemMetadataRepo()
		uploadSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "b": storeB, "c": storeC})

		data := makeTestData(blockSize * dataShards * stripes)
		key := fmt.Sprintf("unittest/reconstruction-reuses-buffers-%d.bin", stripes)
		params := testParams()
		params.BlockSize = blockSize
		if err := uploadSvc.UploadFile(ctx, key, tempFileWithData(t, data), params); err != nil {
			t.Fatalf("UploadFile (%d stripes): %v", stripes, err)
		}

		readSvc := newFileServiceWithStores(t, metadataRepo, map[string]*memstore.Store{"a": storeA, "c": storeC}) // b missing: reconstructed via parity

		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if err := readSvc.DownloadFile(ctx, key, io.Discard, nil); err != nil {
			t.Fatalf("DownloadFile with one bucket missing across %d stripes: %v", stripes, err)
		}
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}

	const n = 10
	allocN := measureAlloc(t, n)
	alloc10N := measureAlloc(t, 10*n)
	t.Logf("bytes allocated by DownloadFile: %d at %d stripes, %d at %d stripes", allocN, n, alloc10N, 10*n)

	if ratio := float64(alloc10N) / float64(allocN); ratio > 4 {
		t.Errorf("allocation grew %.1fx from %d to %d stripes (%d -> %d bytes), want well under the 10x stripe-count growth a per-stripe allocation would cause: reconstruction is not reusing its backing buffers", ratio, n, 10*n, allocN, alloc10N)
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
