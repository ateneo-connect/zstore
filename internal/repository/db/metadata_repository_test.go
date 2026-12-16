package db

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/zzenonn/zstore/internal/domain"
)

// pagingQueryClient is a fake dynamoDBAPI whose Query serves a fixed
// list of pages in order, reporting LastEvaluatedKey on every page but
// the last - exactly the shape a real DynamoDB table returns for a
// listing too large for one page (1 MB). Every other method panics if
// called: this fake is only ever used to exercise ListMetadataByPrefix.
type pagingQueryClient struct {
	dynamoDBAPI
	pages      [][]map[string]types.AttributeValue
	queryCalls int
}

func (c *pagingQueryClient) Query(ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	idx := c.queryCalls
	c.queryCalls++
	if idx >= len(c.pages) {
		return nil, fmt.Errorf("Query called %d times, only %d pages configured", c.queryCalls, len(c.pages))
	}
	out := &dynamodb.QueryOutput{Items: c.pages[idx]}
	if idx+1 < len(c.pages) {
		out.LastEvaluatedKey = map[string]types.AttributeValue{
			"page": &types.AttributeValueMemberN{Value: fmt.Sprintf("%d", idx+1)},
		}
	}
	return out, nil
}

// metadataItem marshals a minimal ObjectMetadata into the attribute map
// form Query would return it in.
func metadataItem(t *testing.T, fileName string) map[string]types.AttributeValue {
	t.Helper()
	item, err := attributevalue.MarshalMap(domain.ObjectMetadata{
		Prefix: "unittest", FileName: fileName, FormatVersion: domain.FormatVersion,
	})
	if err != nil {
		t.Fatalf("MarshalMap: %v", err)
	}
	return item
}

// TestListMetadataByPrefix_FollowsAllPages covers S8: a listing split
// across multiple pages (LastEvaluatedKey set on every page but the
// last) must return every item across all of them, not just the first
// page - and must stop calling Query once a page reports no
// LastEvaluatedKey.
func TestListMetadataByPrefix_FollowsAllPages(t *testing.T) {
	client := &pagingQueryClient{
		pages: [][]map[string]types.AttributeValue{
			{metadataItem(t, "a.bin"), metadataItem(t, "b.bin")},
			{metadataItem(t, "c.bin"), metadataItem(t, "d.bin")},
			{metadataItem(t, "e.bin")},
		},
	}
	repo := MetadataRepository{client: client, tableName: "objects"}

	got, err := repo.ListMetadataByPrefix(context.Background(), "unittest")
	if err != nil {
		t.Fatalf("ListMetadataByPrefix: %v", err)
	}
	if client.queryCalls != 3 {
		t.Errorf("Query was called %d times, want exactly 3 (one per page)", client.queryCalls)
	}
	wantNames := []string{"a.bin", "b.bin", "c.bin", "d.bin", "e.bin"}
	if len(got) != len(wantNames) {
		t.Fatalf("got %d items, want %d: %+v", len(got), len(wantNames), got)
	}
	for i, m := range got {
		if m.FileName != wantNames[i] {
			t.Errorf("item %d: FileName = %q, want %q", i, m.FileName, wantNames[i])
		}
	}
}

// TestListMetadataByPrefix_SinglePageStopsAfterOneQuery checks that a
// listing that fits in one page (no LastEvaluatedKey) does not call
// Query again.
func TestListMetadataByPrefix_SinglePageStopsAfterOneQuery(t *testing.T) {
	client := &pagingQueryClient{
		pages: [][]map[string]types.AttributeValue{
			{metadataItem(t, "only.bin")},
		},
	}
	repo := MetadataRepository{client: client, tableName: "objects"}

	got, err := repo.ListMetadataByPrefix(context.Background(), "unittest")
	if err != nil {
		t.Fatalf("ListMetadataByPrefix: %v", err)
	}
	if client.queryCalls != 1 {
		t.Errorf("Query was called %d times, want exactly 1", client.queryCalls)
	}
	if len(got) != 1 || got[0].FileName != "only.bin" {
		t.Errorf("got %+v, want exactly one item named only.bin", got)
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

// TestObjectMetadata_ItemSizeIndependentOfObjectSize moved from
// internal/service/upload_download_test.go: it marshals metadata
// directly and constructs no repository, but lives here (not in
// internal/service) so that package carries no DynamoDB
// attributevalue/types import that nothing else in it needs.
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
