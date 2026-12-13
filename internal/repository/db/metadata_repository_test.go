package db

import (
	"context"
	"fmt"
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
