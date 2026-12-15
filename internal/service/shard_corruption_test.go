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
// key for one shard of a stored object, using the same placement the
// service itself would.
func shardStoreAndKey(t *testing.T, fileService *FileService, stores map[string]*memstore.Store, meta domain.ObjectMetadata, shard int) (*memstore.Store, string) {
	t.Helper()
	seed := placement.SeedFromUploadID(meta.UploadID)
	bucketName, err := fileService.shardBucket(meta, seed, shard)
	if err != nil {
		t.Fatalf("shardBucket: %v", err)
	}
	key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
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

func TestUploadFile_FramedRoundTrip_VariousSizes(t *testing.T) {
	p := testParams()                              // DataShards=4, ParityShards=2, BlockSize=16
	stripeBytes := p.DataShards * int(p.BlockSize) // 64

	sizes := []int{1, stripeBytes - 1, stripeBytes, stripeBytes + 1, stripeBytes*3 - 1, stripeBytes * 3, stripeBytes*3 + 7}

	for _, size := range sizes {
		size := size
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()

			data := makeTestData(size)
			key := fmt.Sprintf("unittest/framed-%d.bin", size)
			if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
				t.Fatalf("UploadFile: %v", err)
			}
			meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
			if err != nil {
				t.Fatalf("GetMetadata: %v", err)
			}

			total := p.DataShards + p.ParityShards
			for shard := 0; shard < total; shard++ {
				store, shardKey := shardStoreAndKey(t, fileService, stores, meta, shard)
				raw, ok := store.Get(shardKey)
				if !ok {
					t.Fatalf("shard %d object missing", shard)
				}
				header := shardHeader(meta.DataShards, meta.ParityShards, shard, uint32(meta.BlockSize), meta.UploadID, meta.OriginalSize)
				wantSize, err := shardobjectformat.ObjectSize(header)
				if err != nil {
					t.Fatalf("ObjectSize: %v", err)
				}
				if int64(len(raw)) != wantSize {
					t.Errorf("shard %d: stored size %d, want %d", shard, len(raw), wantSize)
				}
			}

			var out bytes.Buffer
			if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
				t.Fatalf("DownloadFile: %v", err)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatalf("round trip mismatch for size %d: got %d bytes, want %d", size, out.Len(), len(data))
			}
		})
	}
}

func TestDownloadFile_OneFlippedBlockByte_RecoversAndLogsWarning(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams()

	data := makeTestData(900) // several stripes
	key := "unittest/one-flip.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0)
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
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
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

// TestDownloadFile_RepeatedChecksumMissesInOneShard_StillSucceeds covers
// the rule that a checksum mismatch is data damage, not a bucket failure:
// three different stripes of the same shard are each given one bad block,
// and the download must still succeed, substituting a spare for just
// those three stripes while every other stripe keeps using the shard.
func TestDownloadFile_RepeatedChecksumMissesInOneShard_StillSucceeds(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams()

	data := makeTestData(900)
	key := "unittest/checksum-not-bucket-failure.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0)
	raw, ok := store.Get(shardKey)
	if !ok {
		t.Fatalf("shard object missing before corruption")
	}
	header := shardHeader(meta.DataShards, meta.ParityShards, 0, uint32(meta.BlockSize), meta.UploadID, meta.OriginalSize)
	stripeCount, err := shardobjectformat.StripeCount(header)
	if err != nil {
		t.Fatalf("StripeCount: %v", err)
	}
	stripes := int(stripeCount)
	if stripes < 3 {
		t.Fatalf("test needs at least 3 stripes, got %d", stripes)
	}
	corrupted := raw
	for _, stripeIdx := range []int{0, 1, 2} {
		corrupted = flipByte(corrupted, blockDataOffset(int(meta.BlockSize), stripeIdx))
	}
	store.Put(shardKey, corrupted)

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with 3 checksum mismatches in one shard: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with repeated checksum mismatches in one shard")
	}
}

// TestDownloadFile_ShardRetiresAfterMaxChecksumMisses corrupts every
// stripe of one shard - far more than maxChecksumMisses, though each
// stripe individually only ever has this one bad block, well within
// parity. The shard must be retired after maxChecksumMisses misses (a
// log entry says so) and the rest of the object recovered via a spare,
// rather than reporting one checksum-miss note per corrupt block forever.
func TestDownloadFile_ShardRetiresAfterMaxChecksumMisses(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams()

	data := makeTestData(1200)
	key := "unittest/many-checksum-misses.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0)
	raw, ok := store.Get(shardKey)
	if !ok {
		t.Fatalf("shard object missing before corruption")
	}
	header := shardHeader(meta.DataShards, meta.ParityShards, 0, uint32(meta.BlockSize), meta.UploadID, meta.OriginalSize)
	stripeCount, err := shardobjectformat.StripeCount(header)
	if err != nil {
		t.Fatalf("StripeCount: %v", err)
	}
	stripes := int(stripeCount)
	if stripes <= maxChecksumMisses {
		t.Fatalf("test needs more than %d stripes, got %d", maxChecksumMisses, stripes)
	}

	corrupted := raw
	for stripeIdx := 0; stripeIdx < stripes; stripeIdx++ {
		corrupted = flipByte(corrupted, blockDataOffset(int(meta.BlockSize), stripeIdx))
	}
	store.Put(shardKey, corrupted)

	hook := test.NewGlobal()
	defer hook.Reset()
	prevLevel := log.GetLevel()
	log.SetLevel(log.WarnLevel)
	defer log.SetLevel(prevLevel)

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with every block of one shard corrupted: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch after a shard was retired mid-download")
	}

	var retired bool
	for _, e := range hook.AllEntries() {
		if strings.Contains(e.Message, "retired after") && strings.Contains(e.Message, shardKey) {
			retired = true
			break
		}
	}
	if !retired {
		t.Error("expected a log entry reporting the shard was retired after too many checksum misses")
	}
}

// TestGoldfish_FlippedBlockPlusDeletedShardPlusFlippedBlock_Succeeds is the
// end-to-end form of the decoder's goldfish review case (a): a checksum
// miss in shard 0 at stripe 0 borrows a spare the same stripe that shard
// 1's permanent loss needs a spare of its own, and a later checksum miss
// in shard 2 at stripe 1 must still find a spare available. Before the
// fix, the stripe-1 miss failed with ErrStripeUnrecoverable even though
// only two shards were ever bad in the same stripe (parity_shards).
func TestGoldfish_FlippedBlockPlusDeletedShardPlusFlippedBlock_Succeeds(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams() // DataShards=4, ParityShards=2

	data := makeTestData(900) // several stripes
	key := "unittest/goldfish-flip-delete-flip.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	store0, key0 := shardStoreAndKey(t, fileService, stores, meta, 0)
	raw0, ok := store0.Get(key0)
	if !ok {
		t.Fatalf("shard 0 object missing before corruption")
	}
	store0.Put(key0, flipByte(raw0, blockDataOffset(int(meta.BlockSize), 0))) // stripe 0

	store1, key1 := shardStoreAndKey(t, fileService, stores, meta, 1)
	if err := store1.Delete(ctx, key1); err != nil {
		t.Fatalf("delete shard 1: %v", err)
	}

	store2, key2 := shardStoreAndKey(t, fileService, stores, meta, 2)
	raw2, ok := store2.Get(key2)
	if !ok {
		t.Fatalf("shard 2 object missing before corruption")
	}
	store2.Put(key2, flipByte(raw2, blockDataOffset(int(meta.BlockSize), 1))) // stripe 1

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with a flipped block, a deleted shard and another flipped block: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch: a healthy spare was lost to a same-stripe permanent reassignment")
	}
}

func TestDownloadFile_BadBlocksAcrossDifferentShards_WithinParity_Succeeds(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams() // ParityShards = 2

	data := makeTestData(900)
	key := "unittest/multi-shard-bad-blocks.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	// One bad block each in parityShards different shards, each at a
	// different stripe - no single stripe has more than one bad block,
	// but the shard-level spread exercises substitution across several
	// distinct shards.
	for shard := 0; shard < p.ParityShards; shard++ {
		store, shardKey := shardStoreAndKey(t, fileService, stores, meta, shard)
		raw, ok := store.Get(shardKey)
		if !ok {
			t.Fatalf("shard %d object missing before corruption", shard)
		}
		store.Put(shardKey, flipByte(raw, blockDataOffset(int(meta.BlockSize), shard)))
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with bad blocks spread across %d shards: %v", p.ParityShards, err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with bad blocks spread across different shards")
	}
}

func TestDownloadFile_ParityManyBadBlocksInOneStripe_Succeeds(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams() // ParityShards = 2

	data := makeTestData(900)
	key := "unittest/one-stripe-parity-bad.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	const stripeIdx = 0
	for shard := 0; shard < p.ParityShards; shard++ {
		store, shardKey := shardStoreAndKey(t, fileService, stores, meta, shard)
		raw, ok := store.Get(shardKey)
		if !ok {
			t.Fatalf("shard %d object missing before corruption", shard)
		}
		store.Put(shardKey, flipByte(raw, blockDataOffset(int(meta.BlockSize), stripeIdx)))
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
		t.Fatalf("DownloadFile with %d bad blocks in one stripe (= parity_shards): %v", p.ParityShards, err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with parity_shards bad blocks in one stripe")
	}
}

func TestDownloadFile_TooManyBadBlocksInOneStripe_FailsUnrecoverable(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams() // ParityShards = 2

	data := makeTestData(900)
	key := "unittest/one-stripe-too-many-bad.bin"
	if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	const stripeIdx = 0
	for shard := 0; shard < p.ParityShards+1; shard++ {
		store, shardKey := shardStoreAndKey(t, fileService, stores, meta, shard)
		raw, ok := store.Get(shardKey)
		if !ok {
			t.Fatalf("shard %d object missing before corruption", shard)
		}
		store.Put(shardKey, flipByte(raw, blockDataOffset(int(meta.BlockSize), stripeIdx)))
	}

	var out bytes.Buffer
	err = fileService.DownloadFile(ctx, key, &out, nil)
	if err == nil {
		t.Fatal("expected an error with more than parity_shards bad blocks in one stripe, got nil")
	}
	if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
		t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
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

func TestDownloadFile_WholeShardCorruptionVariants_TreatedAsMissing(t *testing.T) {
	kinds := []string{"bad_header_crc", "truncated", "extra_bytes"}

	for _, kind := range kinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
			ctx := context.Background()
			p := testParams()

			data := makeTestData(900)
			key := fmt.Sprintf("unittest/whole-shard-%s.bin", kind)
			if err := fileService.UploadFile(ctx, key, tempFileWithData(t, data), p); err != nil {
				t.Fatalf("UploadFile: %v", err)
			}
			meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
			if err != nil {
				t.Fatalf("GetMetadata: %v", err)
			}

			store, shardKey := shardStoreAndKey(t, fileService, stores, meta, 0)
			raw, ok := store.Get(shardKey)
			if !ok {
				t.Fatalf("shard object missing before corruption")
			}
			store.Put(shardKey, corruptWholeShard(kind)(raw))

			var out bytes.Buffer
			if err := fileService.DownloadFile(ctx, key, &out, nil); err != nil {
				t.Fatalf("DownloadFile with one %s shard (within parity): %v", kind, err)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatalf("round trip mismatch with one %s shard", kind)
			}
		})
	}
}

// TestDownloadFile_ShardFromAnotherUpload_TreatedAsMissing covers the
// specific case of a shard whose header is internally valid (correct
// magic, version and header CRC - it really was written by this package)
// but belongs to a different upload: copying another object's shard 0
// into this object's key simulates a shard stored under the wrong key.
func TestDownloadFile_ShardFromAnotherUpload_TreatedAsMissing(t *testing.T) {
	fileService, stores := newTestFileService(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()
	p := testParams()

	dataA := makeTestData(900)
	keyA := "unittest/swap-a.bin"
	if err := fileService.UploadFile(ctx, keyA, tempFileWithData(t, dataA), p); err != nil {
		t.Fatalf("UploadFile A: %v", err)
	}
	metaA, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(keyA), baseOf(keyA))
	if err != nil {
		t.Fatalf("GetMetadata A: %v", err)
	}

	dataB := makeTestData(901) // same shard layout, different upload_id
	keyB := "unittest/swap-b.bin"
	if err := fileService.UploadFile(ctx, keyB, tempFileWithData(t, dataB), p); err != nil {
		t.Fatalf("UploadFile B: %v", err)
	}
	metaB, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(keyB), baseOf(keyB))
	if err != nil {
		t.Fatalf("GetMetadata B: %v", err)
	}

	storeA, shardKeyA := shardStoreAndKey(t, fileService, stores, metaA, 0)
	storeB, shardKeyB := shardStoreAndKey(t, fileService, stores, metaB, 0)
	rawB, ok := storeB.Get(shardKeyB)
	if !ok {
		t.Fatalf("shard object for B missing")
	}
	storeA.Put(shardKeyA, rawB)

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, keyA, &out, nil); err != nil {
		t.Fatalf("DownloadFile A after shard 0 was overwritten with B's shard: %v", err)
	}
	if !bytes.Equal(out.Bytes(), dataA) {
		t.Fatal("round trip mismatch after a shard from another upload was substituted in")
	}
}
