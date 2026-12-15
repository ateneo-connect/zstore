package db

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
	"github.com/zzenonn/zstore/internal/service"
)

// recordingGetClient is a fake dynamoDBAPI recording every GetItem
// call, serving a fixed item (nil means "not found") or a fixed
// error. Every other method panics if called.
type recordingGetClient struct {
	dynamoDBAPI
	calls []*dynamodb.GetItemInput
	item  map[string]types.AttributeValue
	err   error
}

func (c *recordingGetClient) GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	c.calls = append(c.calls, params)
	if c.err != nil {
		return nil, c.err
	}
	return &dynamodb.GetItemOutput{Item: c.item}, nil
}

// assertConsistentRead checks that calls has exactly one GetItem
// request, that it asked for ConsistentRead=true, and that it
// targeted table/prefix/fileName exactly.
func assertConsistentRead(t *testing.T, calls []*dynamodb.GetItemInput, table, prefix, fileName string) {
	t.Helper()
	if len(calls) != 1 {
		t.Fatalf("GetItem called %d times, want exactly 1", len(calls))
	}
	c := calls[0]
	if c.ConsistentRead == nil || !*c.ConsistentRead {
		t.Errorf("ConsistentRead = %v, want true", c.ConsistentRead)
	}
	if aws.ToString(c.TableName) != table {
		t.Errorf("TableName = %q, want %q", aws.ToString(c.TableName), table)
	}
	gotPrefix, _ := c.Key["prefix"].(*types.AttributeValueMemberS)
	gotFile, _ := c.Key["file_name"].(*types.AttributeValueMemberS)
	if gotPrefix == nil || gotPrefix.Value != prefix {
		t.Errorf("Key[prefix] = %v, want %q", gotPrefix, prefix)
	}
	if gotFile == nil || gotFile.Value != fileName {
		t.Errorf("Key[file_name] = %v, want %q", gotFile, fileName)
	}
}

// TestGetMetadataRequestsStrongConsistency covers "Repository request
// and error contract": every GetMetadata call must request
// ConsistentRead=true for the configured table and exact key,
// regardless of whether the item exists or the SDK call itself fails.
func TestGetMetadataRequestsStrongConsistency(t *testing.T) {
	t.Run("existing item", func(t *testing.T) {
		client := &recordingGetClient{item: metadataItem(t, "a.bin")}
		repo := MetadataRepository{client: client, tableName: "objects"}

		got, err := repo.GetMetadata(context.Background(), "unittest", "a.bin")
		if err != nil {
			t.Fatalf("GetMetadata: %v", err)
		}
		if got.FileName != "a.bin" {
			t.Errorf("FileName = %q, want %q", got.FileName, "a.bin")
		}
		assertConsistentRead(t, client.calls, "objects", "unittest", "a.bin")
	})

	t.Run("absent item", func(t *testing.T) {
		client := &recordingGetClient{item: nil}
		repo := MetadataRepository{client: client, tableName: "objects"}

		_, err := repo.GetMetadata(context.Background(), "unittest", "missing.bin")
		if !errors.Is(err, zerrors.ErrMetadataNotFound) {
			t.Fatalf("GetMetadata: err = %v, want ErrMetadataNotFound", err)
		}
		assertConsistentRead(t, client.calls, "objects", "unittest", "missing.bin")
	})

	t.Run("SDK failure", func(t *testing.T) {
		client := &recordingGetClient{err: errors.New("throttled")}
		repo := MetadataRepository{client: client, tableName: "objects"}

		_, err := repo.GetMetadata(context.Background(), "unittest", "x.bin")
		if err == nil {
			t.Fatal("GetMetadata: expected a contextual repository error, got nil")
		}
		assertConsistentRead(t, client.calls, "objects", "unittest", "x.bin")
	})
}

// staleAwareDynamoClient is a fake dynamoDBAPI modeling a table with
// eventually-consistent replicas: an eventually-consistent GetItem
// (ConsistentRead false or unset) always returns the previous value a
// key had, one write behind the strongly-consistent (current) one -
// the shape a real stale replica takes right after a key's latest
// write, not yet caught up. PutItem/DeleteItem require pre-marshaled
// items/keys, matching what MetadataRepository actually sends.
type staleAwareDynamoClient struct {
	dynamoDBAPI
	mu      sync.Mutex
	current map[string]map[string]types.AttributeValue
	stale   map[string]map[string]types.AttributeValue
}

func staleAwareKey(item map[string]types.AttributeValue) string {
	p, _ := item["prefix"].(*types.AttributeValueMemberS)
	f, _ := item["file_name"].(*types.AttributeValueMemberS)
	return p.Value + "/" + f.Value
}

func (c *staleAwareDynamoClient) PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current == nil {
		c.current = map[string]map[string]types.AttributeValue{}
		c.stale = map[string]map[string]types.AttributeValue{}
	}
	k := staleAwareKey(params.Item)
	if prev, ok := c.current[k]; ok {
		c.stale[k] = prev
	}
	c.current[k] = params.Item
	return &dynamodb.PutItemOutput{}, nil
}

func (c *staleAwareDynamoClient) GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := staleAwareKey(params.Key)
	consistent := params.ConsistentRead != nil && *params.ConsistentRead
	table := c.current
	if !consistent {
		table = c.stale
	}
	item, ok := table[k]
	if !ok {
		return &dynamodb.GetItemOutput{}, nil
	}
	return &dynamodb.GetItemOutput{Item: item}, nil
}

func (c *staleAwareDynamoClient) DeleteItem(ctx context.Context, params *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := staleAwareKey(params.Key)
	delete(c.current, k)
	delete(c.stale, k)
	return &dynamodb.DeleteItemOutput{}, nil
}

// buildStaleAwareFileService wires the real MetadataRepository (over
// staleAwareDynamoClient) into a real service.FileService backed by
// in-memory object stores, so these tests exercise the production
// GetMetadata call path end to end, not just the repository method in
// isolation. The returned MetadataRepository lets a test independently
// confirm the latest record's identity - itself reading with the same
// strongly consistent contract GetMetadata always uses now.
func buildStaleAwareFileService(t *testing.T, bucketNames ...string) (*service.FileService, MetadataRepository, map[string]*memstore.Store) {
	t.Helper()
	client := &staleAwareDynamoClient{}
	metadataRepo := NewMetadataRepository(client, "objects")

	registry := placement.NewBucketRegistry()
	stores := make(map[string]*memstore.Store, len(bucketNames))
	for _, name := range bucketNames {
		store := memstore.New(name, "s3")
		stores[name] = store
		if err := registry.RegisterBucket(name, store); err != nil {
			t.Fatalf("register bucket %s: %v", name, err)
		}
	}
	return service.NewFileService(registry, &metadataRepo, placement.RoundRobinStrategy), metadataRepo, stores
}

func shardCountFor(dataShards, parityShards int) int { return dataShards + parityShards }

// tempFileWithBytes writes data to a fresh temp file and returns it
// open for reading from the start, since UploadFile takes a *os.File.
func tempFileWithBytes(t *testing.T, data []byte) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "strong-read-src-*")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	if _, err := f.Seek(0, 0); err != nil {
		t.Fatalf("seek temp file: %v", err)
	}
	return f
}

// TestUploadConsistentLookupCleansLatestPreviousShards covers upload's
// "Latest previous record drives cleanup": a third sequential upload
// to the same key must look up the immediately preceding (second)
// upload's record - not an older, merely eventually-visible one - and
// clean up only that preceding upload's shards.
func TestUploadConsistentLookupCleansLatestPreviousShards(t *testing.T) {
	fileService, metadataRepo, stores := buildStaleAwareFileService(t, "bucket-a")
	ctx := context.Background()
	key := "unittest/consistent-upload.bin"
	params := service.UploadParams{DataShards: 1, ParityShards: 1, BlockSize: 16}

	upload := func(data []byte) domain.ObjectMetadata {
		t.Helper()
		f := tempFileWithBytes(t, data)
		if err := fileService.UploadFile(ctx, key, f, params); err != nil {
			t.Fatalf("UploadFile: %v", err)
		}
		meta, err := metadataRepo.GetMetadata(ctx, "unittest", "consistent-upload.bin")
		if err != nil {
			t.Fatalf("GetMetadata: %v", err)
		}
		return meta
	}

	_ = upload(makeBytes(300, 1))
	meta2 := upload(makeBytes(300, 2))
	meta3 := upload(makeBytes(300, 3))

	total := shardCountFor(params.DataShards, params.ParityShards)
	store := stores["bucket-a"]

	for shard := 0; shard < total; shard++ {
		oldKey := domain.ShardKey(meta2.Prefix, meta2.FileName, meta2.UploadID, shard)
		if store.Has(oldKey) {
			t.Errorf("shard %d of the immediately preceding upload (%s) still present after the next upload", shard, meta2.UploadID)
		}
		curKey := domain.ShardKey(meta3.Prefix, meta3.FileName, meta3.UploadID, shard)
		if !store.Has(curKey) {
			t.Errorf("shard %d of the latest upload (%s) missing", shard, meta3.UploadID)
		}
	}
}

// TestDeleteConsistentLookupTargetsLatestShards covers the metadata
// delta's "Immediate delete uses the same point-read contract": delete
// immediately following a successful overwrite must read the latest
// record and remove that record's shards, not the stale upload ID an
// eventually-consistent read would still return.
func TestDeleteConsistentLookupTargetsLatestShards(t *testing.T) {
	fileService, metadataRepo, stores := buildStaleAwareFileService(t, "bucket-a")
	ctx := context.Background()
	key := "unittest/consistent-delete.bin"
	params := service.UploadParams{DataShards: 1, ParityShards: 1, BlockSize: 16}

	f1 := tempFileWithBytes(t, makeBytes(300, 1))
	if err := fileService.UploadFile(ctx, key, f1, params); err != nil {
		t.Fatalf("UploadFile (1): %v", err)
	}

	f2 := tempFileWithBytes(t, makeBytes(300, 2))
	if err := fileService.UploadFile(ctx, key, f2, params); err != nil {
		t.Fatalf("UploadFile (2): %v", err)
	}
	meta2, err := metadataRepo.GetMetadata(ctx, "unittest", "consistent-delete.bin")
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	if err := fileService.DeleteFile(ctx, key); err != nil {
		t.Fatalf("DeleteFile: %v", err)
	}

	total := shardCountFor(params.DataShards, params.ParityShards)
	store := stores["bucket-a"]
	for shard := 0; shard < total; shard++ {
		latestKey := domain.ShardKey(meta2.Prefix, meta2.FileName, meta2.UploadID, shard)
		if store.Has(latestKey) {
			t.Errorf("shard %d of the latest upload (%s) still present after delete", shard, meta2.UploadID)
		}
	}
	if _, err := metadataRepo.GetMetadata(ctx, "unittest", "consistent-delete.bin"); err == nil {
		t.Error("expected the metadata record to be gone after delete")
	}
}

// makeBytes returns n bytes of value b repeated, distinct content per
// upload attempt so a mistakenly-stale read is easy to notice.
func makeBytes(n int, b byte) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = b
	}
	return data
}
