package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	log "github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
	"github.com/zzenonn/zstore/internal/shardobjectformat"
)

// shardStoreAndKey resolves the bucket's *memstore.Store and the shard's
// key for one (segment, shard) pair of a stored version-2 object, using
// the same placement the service itself would.
func shardStoreAndKey(t *testing.T, fileService *FileService, stores map[string]*memstore.Store, meta domain.ObjectMetadata, segIdx, shard int) (*memstore.Store, string) {
	t.Helper()
	seed := placement.SeedFromUploadID(meta.UploadID)
	bucketName, err := fileService.shardBucket(meta, seed, segIdx, shard)
	if err != nil {
		t.Fatalf("shardBucket: %v", err)
	}
	key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, segIdx, shard)
	return stores[bucketName], key
}

// flipByte returns a copy of data with the bit at position pos flipped.
func flipByte(data []byte, pos int) []byte {
	out := append([]byte(nil), data...)
	out[pos] ^= 0x01
	return out
}

// blockDataOffset returns the byte offset, within a shard object, of the
// first data byte (just past the CRC) of stripe idx.
func blockDataOffset(blockSize int, idx int) int {
	return shardobjectformat.HeaderSize + idx*(4+blockSize) + 4
}

func TestUploadFileV2_FramedRoundTrip_VariousSizes(t *testing.T) {
	p := testV2Params()                            // DataShards=4, ParityShards=2, SegmentSize=200, BlockSize=16
	stripeBytes := p.DataShards * int(p.BlockSize) // 64
	segmentBytes := int(p.SegmentSize)             // 200

	sizes := []int{1, stripeBytes - 1, stripeBytes, stripeBytes + 1, segmentBytes - 1, segmentBytes, segmentBytes + 1, segmentBytes*3 + 7}

	for _, size := range sizes {
		size := size
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()

			data := makeTestData(size)
			key := fmt.Sprintf("unittest/v2-framed-%d.bin", size)
			if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, data), p); err != nil {
				t.Fatalf("UploadFileV2: %v", err)
			}
			meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
			if err != nil {
				t.Fatalf("GetMetadata: %v", err)
			}

			total := p.DataShards + p.ParityShards
			segCount := domain.SegmentCount(meta.OriginalSize, meta.SegmentSize)
			for seg := 0; seg < segCount; seg++ {
				segLen := domain.SegmentLength(meta.OriginalSize, meta.SegmentSize, seg)
				stripes := domain.StripesIn(segLen, int(meta.BlockSize), meta.DataShards)
				wantSize := int64(shardobjectformat.HeaderSize) + stripes*(4+meta.BlockSize)
				for shard := 0; shard < total; shard++ {
					store, shardKey := shardStoreAndKey(t, fileService, stores, meta, seg, shard)
					raw, ok := store.Get(shardKey)
					if !ok {
						t.Fatalf("segment %d shard %d: shard object missing", seg, shard)
					}
					if int64(len(raw)) != wantSize {
						t.Errorf("segment %d shard %d: stored size %d, want %d (40 + %d stripes * (4+%d))", seg, shard, len(raw), wantSize, stripes, meta.BlockSize)
					}
				}
			}

			var out bytes.Buffer
			if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
				t.Fatalf("DownloadFile: %v", err)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatalf("round trip mismatch for size %d: got %d bytes, want %d", size, out.Len(), len(data))
			}
		})
	}
}

func TestDownloadFileV2_OneFlippedBlockByte_RecoversAndLogsWarning(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testV2Params()

	data := makeTestData(900) // several stripes across 5 segments
	key := "unittest/v2-one-flip.bin"
	if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0, 0)
	raw, ok := store.Get(shardKey)
	if !ok {
		t.Fatalf("shard object missing before corruption")
	}
	corrupted := flipByte(raw, blockDataOffset(int(meta.BlockSize), 1))
	store.Put(shardKey, corrupted)

	hook := test.NewGlobal()
	defer hook.Reset()
	prevLevel := log.GetLevel()
	log.SetLevel(log.WarnLevel)
	defer log.SetLevel(prevLevel)

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile after flipping one block byte: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch after flipping one block byte")
	}

	var found bool
	for _, e := range hook.AllEntries() {
		if e.Level == log.WarnLevel && strings.Contains(e.Message, shardKey) {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected a warning naming the rejected shard's key, got none")
	}
}

// TestDownloadFileV2_ChecksumMismatchDoesNotCountTowardBucketFailureLimit
// covers the brief's explicit rule: a checksum mismatch is data damage,
// not a bucket failure. Three different stripes of the same shard are
// each given one bad block (well within the bucket failure limit of 1),
// and the download must still succeed because none of those failures
// mark the bucket down.
func TestDownloadFileV2_ChecksumMismatchDoesNotCountTowardBucketFailureLimit(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testV2Params()

	data := makeTestData(900)
	key := "unittest/v2-checksum-not-bucket-failure.bin"
	if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0, 0)
	raw, ok := store.Get(shardKey)
	if !ok {
		t.Fatalf("shard object missing before corruption")
	}
	stripes := int(domain.StripesIn(domain.SegmentLength(meta.OriginalSize, meta.SegmentSize, 0), int(meta.BlockSize), meta.DataShards))
	if stripes < 3 {
		t.Fatalf("test needs at least 3 stripes in segment 0, got %d", stripes)
	}
	corrupted := raw
	for _, stripeIdx := range []int{0, 1, 2} {
		corrupted = flipByte(corrupted, blockDataOffset(int(meta.BlockSize), stripeIdx))
	}
	store.Put(shardKey, corrupted)

	fileService.SetBucketFailureLimit(1)

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile with 3 checksum mismatches (limit=1): %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with repeated checksum mismatches in one shard")
	}
}

func TestDownloadFileV2_BadBlocksAcrossDifferentShards_WithinParity_Succeeds(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testV2Params() // ParityShards = 2

	data := makeTestData(900)
	key := "unittest/v2-multi-shard-bad-blocks.bin"
	if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	// One bad block each in parityShards different shards, each at a
	// different stripe of segment 0 - no single stripe has more than one
	// bad block, but the shard-level spread exercises substitution across
	// several distinct shards within one segment.
	for shard := 0; shard < p.ParityShards; shard++ {
		store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0, shard)
		raw, ok := store.Get(shardKey)
		if !ok {
			t.Fatalf("shard %d object missing before corruption", shard)
		}
		store.Put(shardKey, flipByte(raw, blockDataOffset(int(meta.BlockSize), shard)))
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile with bad blocks spread across %d shards: %v", p.ParityShards, err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with bad blocks spread across different shards")
	}
}

func TestDownloadFileV2_ParityManyBadBlocksInOneStripe_Succeeds(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testV2Params() // ParityShards = 2

	data := makeTestData(900)
	key := "unittest/v2-one-stripe-parity-bad.bin"
	if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	const stripeIdx = 0
	for shard := 0; shard < p.ParityShards; shard++ {
		store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0, shard)
		raw, ok := store.Get(shardKey)
		if !ok {
			t.Fatalf("shard %d object missing before corruption", shard)
		}
		store.Put(shardKey, flipByte(raw, blockDataOffset(int(meta.BlockSize), stripeIdx)))
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile with %d bad blocks in one stripe (= parity_shards): %v", p.ParityShards, err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with parity_shards bad blocks in one stripe")
	}
}

func TestDownloadFileV2_TooManyBadBlocksInOneStripe_FailsUnrecoverable(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testV2Params() // ParityShards = 2

	data := makeTestData(900)
	key := "unittest/v2-one-stripe-too-many-bad.bin"
	if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	const stripeIdx = 0
	for shard := 0; shard < p.ParityShards+1; shard++ {
		store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0, shard)
		raw, ok := store.Get(shardKey)
		if !ok {
			t.Fatalf("shard %d object missing before corruption", shard)
		}
		store.Put(shardKey, flipByte(raw, blockDataOffset(int(meta.BlockSize), stripeIdx)))
	}

	var out bytes.Buffer
	err = fileService.DownloadFile(ctx, key, &out, true, false, true)
	if err == nil {
		t.Fatal("expected an error with more than parity_shards bad blocks in one stripe, got nil")
	}
	if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
		t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
	}
	if !strings.Contains(err.Error(), "segment 0") {
		t.Errorf("expected the error to name the segment, got: %v", err)
	}
}

// corruptWholeShard returns a modifier that produces a shard object the
// reading side must treat as entirely missing (never just one bad
// block), for every variant the brief calls out.
func corruptWholeShard(kind string) func(raw []byte) []byte {
	switch kind {
	case "bad_header_crc":
		return func(raw []byte) []byte { return flipByte(raw, 5) } // data_shards byte, inside the header-CRC range
	case "truncated":
		return func(raw []byte) []byte { return raw[:len(raw)-1] }
	case "extra_bytes":
		return func(raw []byte) []byte { return append(append([]byte(nil), raw...), 0xAA) }
	default:
		panic("unknown kind " + kind)
	}
}

func TestDownloadFileV2_WholeShardCorruptionVariants_TreatedAsMissing(t *testing.T) {
	kinds := []string{"bad_header_crc", "truncated", "extra_bytes"}

	for _, kind := range kinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()
			p := testV2Params()

			data := makeTestData(900)
			key := fmt.Sprintf("unittest/v2-whole-shard-%s.bin", kind)
			if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, data), p); err != nil {
				t.Fatalf("UploadFileV2: %v", err)
			}
			meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
			if err != nil {
				t.Fatalf("GetMetadata: %v", err)
			}

			store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0, 0)
			raw, ok := store.Get(shardKey)
			if !ok {
				t.Fatalf("shard object missing before corruption")
			}
			store.Put(shardKey, corruptWholeShard(kind)(raw))

			var out bytes.Buffer
			if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
				t.Fatalf("DownloadFile with one %s shard (within parity): %v", kind, err)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatalf("round trip mismatch with one %s shard", kind)
			}
		})
	}
}

// TestDownloadFileV2_ShardFromAnotherUpload_TreatedAsMissing covers the
// specific case of a shard whose header is internally valid (correct
// magic, version and header CRC - it really was written by this package)
// but belongs to a different upload: copying another object's shard 0 of
// segment 0 into this object's key simulates a shard stored under the
// wrong key.
func TestDownloadFileV2_ShardFromAnotherUpload_TreatedAsMissing(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testV2Params()

	dataA := makeTestData(900)
	keyA := "unittest/v2-swap-a.bin"
	if err := fileService.UploadFileV2(ctx, keyA, tempFileWithData(t, dataA), p); err != nil {
		t.Fatalf("UploadFileV2 A: %v", err)
	}
	metaA, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(keyA), baseOf(keyA))
	if err != nil {
		t.Fatalf("GetMetadata A: %v", err)
	}

	dataB := makeTestData(901) // same segment/shard layout at segment 0, different upload_id
	keyB := "unittest/v2-swap-b.bin"
	if err := fileService.UploadFileV2(ctx, keyB, tempFileWithData(t, dataB), p); err != nil {
		t.Fatalf("UploadFileV2 B: %v", err)
	}
	metaB, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(keyB), baseOf(keyB))
	if err != nil {
		t.Fatalf("GetMetadata B: %v", err)
	}

	storeA, shardKeyA := shardStoreAndKey(t, fileService, stores, metaA, 0, 0)
	storeB, shardKeyB := shardStoreAndKey(t, fileService, stores, metaB, 0, 0)
	rawB, ok := storeB.Get(shardKeyB)
	if !ok {
		t.Fatalf("shard object for B missing")
	}
	storeA.Put(shardKeyA, rawB)

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, keyA, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile A after shard 0 was overwritten with B's shard: %v", err)
	}
	if !bytes.Equal(out.Bytes(), dataA) {
		t.Fatal("round trip mismatch after a shard from another upload was substituted in")
	}
}
