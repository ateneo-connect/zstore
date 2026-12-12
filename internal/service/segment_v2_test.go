package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
)

// newTestFileServiceV2 builds a FileService backed by named in-memory
// stores, returning direct access to each store so tests can inject
// failures (SetFailing, FailKey) or inspect which keys exist.
func newTestFileServiceV2(t *testing.T, bucketNames ...string) (*FileService, map[string]*memstore.Store) {
	t.Helper()
	placer := placement.NewRoundRobinPlacer()
	stores := make(map[string]*memstore.Store, len(bucketNames))
	for i, name := range bucketNames {
		storageType := "s3"
		if i%2 == 1 {
			storageType = "gcs"
		}
		store := memstore.New(name, storageType)
		stores[name] = store
		if err := placer.RegisterBucket(name, store); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	return NewFileService(placer, newMemMetadataRepo()), stores
}

func tempFileWithData(t *testing.T, data []byte) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "zstore-v2-src-*")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	return f
}

func testV2Params() UploadV2Params {
	return UploadV2Params{
		DataShards:       4,
		ParityShards:     2,
		SegmentSize:      200,
		BlockSize:        16,
		ParallelSegments: 2,
	}
}

func TestUploadFileV2_DownloadRoundTrip(t *testing.T) {
	fileService, _ := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(1000) // spans several segments and stripes at SegmentSize=200, BlockSize=16
	src := tempFileWithData(t, data)
	key := "unittest/v2-roundtrip.bin"

	if err := fileService.UploadFileV2(ctx, key, src, testV2Params()); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}

	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if meta.FormatVersion != 2 {
		t.Fatalf("expected FormatVersion 2, got %d", meta.FormatVersion)
	}
	if meta.FileSHA256 == "" {
		t.Error("expected FileSHA256 to be populated")
	}

	// Download via a WriterAt+ReaderAt destination (a real file).
	outFile, err := os.CreateTemp(t.TempDir(), "zstore-v2-out-*")
	if err != nil {
		t.Fatalf("create output file: %v", err)
	}
	fileService.SetParallelSegments(2)
	if err := fileService.DownloadFile(ctx, key, outFile, true, false, true); err != nil {
		t.Fatalf("DownloadFile (file dest): %v", err)
	}
	got, err := os.ReadFile(outFile.Name())
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("file-dest round trip mismatch: got %d bytes, want %d", len(got), len(data))
	}

	// Download via a plain io.Writer destination (exercises the ordered
	// reorder-buffer path, since bytes.Buffer is not an io.WriterAt).
	var buf bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &buf, true, false, true); err != nil {
		t.Fatalf("DownloadFile (writer dest): %v", err)
	}
	if !bytes.Equal(buf.Bytes(), data) {
		t.Fatalf("writer-dest round trip mismatch: got %d bytes, want %d", buf.Len(), len(data))
	}
}

func TestUploadFileV2_DownloadWithDroppedShards(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	data := makeTestData(900)
	src := tempFileWithData(t, data)
	key := "unittest/v2-drops.bin"
	p := testV2Params()

	if err := fileService.UploadFileV2(ctx, key, src, p); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}
	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	// Drop up to parityShards (2) shards of segment 0, one data and one
	// parity index, by deleting their stored objects outright.
	seed := placement.SeedFromUploadID(meta.UploadID)
	droppedKeys := 0
	for _, shard := range []int{0, p.DataShards} { // one data shard, one parity shard
		bucketName, _, err := fileService.placer.PlaceShard(seed, 0, shard)
		if err != nil {
			t.Fatalf("PlaceShard: %v", err)
		}
		shardKey := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, 0, shard)
		if err := stores[bucketName].Delete(ctx, shardKey); err != nil {
			t.Fatalf("drop shard: %v", err)
		}
		droppedKeys++
	}
	if droppedKeys != 2 {
		t.Fatalf("expected to drop 2 shards, dropped %d", droppedKeys)
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile after dropping 2 shards: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("round trip mismatch after drops: got %d bytes, want %d", out.Len(), len(data))
	}
}

func TestUploadFileV2_FailingBucketFallsBack(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	stores["bucket-b"].SetFailing(true)

	data := makeTestData(700)
	src := tempFileWithData(t, data)
	key := "unittest/v2-failing-bucket.bin"

	if err := fileService.UploadFileV2(ctx, key, src, testV2Params()); err != nil {
		t.Fatalf("UploadFileV2 with one failing bucket: %v", err)
	}

	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if len(meta.PlacementOverrides) == 0 {
		t.Error("expected placement overrides to be recorded for shards that fell back off the failing bucket")
	}
	for _, o := range meta.PlacementOverrides {
		if o.BucketName == "bucket-b" {
			t.Errorf("override %+v still points at the failing bucket", o)
		}
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile with one failing bucket: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("round trip mismatch with a failing bucket: got %d bytes, want %d", out.Len(), len(data))
	}
}

func TestUploadFileV2_Overwrite(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b")
	ctx := context.Background()
	key := "unittest/v2-overwrite.bin"
	p := testV2Params()

	dataA := makeTestData(600)
	if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, dataA), p); err != nil {
		t.Fatalf("first UploadFileV2: %v", err)
	}
	metaA, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata after first upload: %v", err)
	}

	dataB := makeTestData(1300)
	if err := fileService.UploadFileV2(ctx, key, tempFileWithData(t, dataB), p); err != nil {
		t.Fatalf("second UploadFileV2 (overwrite): %v", err)
	}
	metaB, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata after overwrite: %v", err)
	}
	if metaB.UploadID == metaA.UploadID {
		t.Fatal("expected a new upload_id on overwrite")
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile after overwrite: %v", err)
	}
	if !bytes.Equal(out.Bytes(), dataB) {
		t.Fatal("expected the overwritten content, got something else")
	}

	// The previous upload's shards must be gone from every store.
	total := p.DataShards + p.ParityShards
	segCountA := domain.SegmentCount(metaA.OriginalSize, metaA.SegmentSize)
	for seg := 0; seg < segCountA; seg++ {
		for shard := 0; shard < total; shard++ {
			oldKey := domain.ShardKey(metaA.Prefix, metaA.FileName, metaA.UploadID, seg, shard)
			for name, store := range stores {
				if store.Has(oldKey) {
					t.Errorf("old shard %s still present in bucket %s after overwrite", oldKey, name)
				}
			}
		}
	}
}

func TestUploadFileV2_CancelledContext(t *testing.T) {
	fileService, _ := newTestFileServiceV2(t, "bucket-a", "bucket-b")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	src := tempFileWithData(t, makeTestData(500))

	done := make(chan error, 1)
	go func() {
		done <- fileService.UploadFileV2(ctx, "unittest/v2-cancel.bin", src, testV2Params())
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
		t.Fatal("UploadFileV2 did not return promptly for a cancelled context")
	}
}

func TestDownloadFileV2_CancelledContext(t *testing.T) {
	fileService, _ := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	key := "unittest/v2-download-cancel.bin"
	src := tempFileWithData(t, makeTestData(500))
	if err := fileService.UploadFileV2(ctx, key, src, testV2Params()); err != nil {
		t.Fatalf("UploadFileV2: %v", err)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() {
		var out bytes.Buffer
		done <- fileService.DownloadFile(cancelledCtx, key, &out, true, false, true)
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error downloading with an already-cancelled context")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("DownloadFile did not return promptly for a cancelled context")
	}
}

func TestDownloadFile_StoredVersion1ItemStillDownloads(t *testing.T) {
	fileService, _ := newTestFileServiceV2(t, "bucket-a", "bucket-b")
	ctx := context.Background()

	key := "unittest/v1-fixture.bin"
	data := makeTestData(512)
	if err := fileService.UploadFile(ctx, key, bytes.NewReader(data), true, 4, 2, 3, 0, "none"); err != nil {
		t.Fatalf("UploadFile (legacy): %v", err)
	}

	meta, err := fileService.metadataRepo.GetMetadata(ctx, dirOf(key), baseOf(key))
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if meta.FormatVersion != 0 {
		t.Fatalf("expected a version-1-style item (FormatVersion 0), got %d", meta.FormatVersion)
	}

	var out bytes.Buffer
	if err := fileService.DownloadFile(ctx, key, &out, true, false, true); err != nil {
		t.Fatalf("DownloadFile on a stored version-1 item: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("version-1 item round trip mismatch")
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
		FormatVersion: 2,
		UploadID:      "0123456789abcdef0123456789abcdef",
		FileSHA256:    fmt.Sprintf("%064x", 0), // 64 hex chars, like a real sha256
		DataShards:    4,
		ParityShards:  2,
		SegmentSize:   1 << 30,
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
		t.Errorf("approx item size %d bytes is larger than expected for fixed-size version-2 metadata", smallSize)
	}

	// Sanity check the digit-count assumption the test above relies on.
	if got, want := len(strconv.FormatInt(small.OriginalSize, 10)), 7; got != want {
		t.Fatalf("expected a 7-digit OriginalSize for the small case, got %d digits", got)
	}
}

func TestUploadFileV2_RejectsEmptyFile(t *testing.T) {
	fileService, _ := newTestFileServiceV2(t, "bucket-a", "bucket-b")
	ctx := context.Background()
	src := tempFileWithData(t, nil)
	err := fileService.UploadFileV2(ctx, "unittest/v2-empty.bin", src, testV2Params())
	if !errors.Is(err, zerrors.ErrEmptyFile) {
		t.Fatalf("expected ErrEmptyFile, got %v", err)
	}
}

func TestUploadFileV2_AllBucketsFailingFails(t *testing.T) {
	fileService, stores := newTestFileServiceV2(t, "bucket-a", "bucket-b", "bucket-c")
	ctx := context.Background()

	// Every bucket failing leaves no fallback that can ever succeed, for
	// any shard.
	for _, store := range stores {
		store.SetFailing(true)
	}

	src := tempFileWithData(t, makeTestData(500))
	err := fileService.UploadFileV2(ctx, "unittest/v2-all-buckets-failing.bin", src, testV2Params())
	if err == nil {
		t.Fatal("expected an error with every bucket failing, got nil")
	}
}
