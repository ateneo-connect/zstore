package db

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	"github.com/zzenonn/zstore/internal/repository/migrate"
)

// fakeMigrateDynamoClient is a fake DynamoDBClient recording every
// table operation a migration issues, so tests can assert the exact
// table name used instead of a hardcoded one. Methods this test never
// configures panic via the embedded nil DynamoDBClient if called,
// matching the style of pagingQueryClient in metadata_repository_test.go.
type fakeMigrateDynamoClient struct {
	DynamoDBClient

	createTableCalls []string
	createTableErr   error

	describeTableCalls []string
	// describeTableTables maps a table name to its ARN for tables that
	// exist; a name absent from this map reports ResourceNotFoundException.
	describeTableTables map[string]string
	describeTableErr    error

	deleteTableCalls []string
	deleteTableErr   error

	listTagsCalls []string
	// listTagsPages maps an ARN to the pages of tags ListTagsOfResource
	// should return in order.
	listTagsPages map[string][]tagPage
	listTagsErr   error
}

type tagPage struct {
	tags []dynamodbtypes.Tag
}

func (f *fakeMigrateDynamoClient) CreateTable(ctx context.Context, params *dynamodb.CreateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	name := aws.ToString(params.TableName)
	f.createTableCalls = append(f.createTableCalls, name)
	if f.createTableErr != nil {
		return nil, f.createTableErr
	}
	// A real table becomes describable (eventually ACTIVE) once created;
	// the fake makes it active immediately so the existence waiter inside
	// Up returns on its first poll instead of sleeping toward its
	// 5-minute limit.
	if f.describeTableTables == nil {
		f.describeTableTables = map[string]string{}
	}
	if _, exists := f.describeTableTables[name]; !exists {
		f.describeTableTables[name] = fmt.Sprintf("arn:aws:dynamodb:us-east-1:123456789012:table/%s", name)
	}
	return &dynamodb.CreateTableOutput{}, nil
}

func (f *fakeMigrateDynamoClient) DescribeTable(ctx context.Context, params *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	name := aws.ToString(params.TableName)
	f.describeTableCalls = append(f.describeTableCalls, name)
	if f.describeTableErr != nil {
		return nil, f.describeTableErr
	}
	arn, ok := f.describeTableTables[name]
	if !ok {
		return nil, &dynamodbtypes.ResourceNotFoundException{Message: aws.String("table not found")}
	}
	return &dynamodb.DescribeTableOutput{
		Table: &dynamodbtypes.TableDescription{
			TableName:   aws.String(name),
			TableArn:    aws.String(arn),
			TableStatus: dynamodbtypes.TableStatusActive,
		},
	}, nil
}

func (f *fakeMigrateDynamoClient) DeleteTable(ctx context.Context, params *dynamodb.DeleteTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	f.deleteTableCalls = append(f.deleteTableCalls, aws.ToString(params.TableName))
	if f.deleteTableErr != nil {
		return nil, f.deleteTableErr
	}
	return &dynamodb.DeleteTableOutput{}, nil
}

func (f *fakeMigrateDynamoClient) ListTagsOfResource(ctx context.Context, params *dynamodb.ListTagsOfResourceInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error) {
	arn := aws.ToString(params.ResourceArn)
	f.listTagsCalls = append(f.listTagsCalls, arn)
	if f.listTagsErr != nil {
		return nil, f.listTagsErr
	}
	pages := f.listTagsPages[arn]
	idx := 0
	if params.NextToken != nil {
		fmt.Sscanf(*params.NextToken, "%d", &idx)
	}
	if idx >= len(pages) {
		return &dynamodb.ListTagsOfResourceOutput{}, nil
	}
	out := &dynamodb.ListTagsOfResourceOutput{Tags: pages[idx].tags}
	if idx+1 < len(pages) {
		out.NextToken = aws.String(fmt.Sprintf("%d", idx+1))
	}
	return out, nil
}

// fakeTaggingClient is a fake TaggingClient recording TagResources and
// UntagResources calls.
type fakeTaggingClient struct {
	TaggingClient

	tagCalls []*resourcegroupstaggingapi.TagResourcesInput
	tagErr   error
	tagOut   *resourcegroupstaggingapi.TagResourcesOutput

	untagCalls []*resourcegroupstaggingapi.UntagResourcesInput
	untagErr   error
	untagOut   *resourcegroupstaggingapi.UntagResourcesOutput
}

func (f *fakeTaggingClient) TagResources(ctx context.Context, params *resourcegroupstaggingapi.TagResourcesInput, optFns ...func(*resourcegroupstaggingapi.Options)) (*resourcegroupstaggingapi.TagResourcesOutput, error) {
	f.tagCalls = append(f.tagCalls, params)
	if f.tagErr != nil {
		return nil, f.tagErr
	}
	if f.tagOut != nil {
		return f.tagOut, nil
	}
	return &resourcegroupstaggingapi.TagResourcesOutput{}, nil
}

func (f *fakeTaggingClient) UntagResources(ctx context.Context, params *resourcegroupstaggingapi.UntagResourcesInput, optFns ...func(*resourcegroupstaggingapi.Options)) (*resourcegroupstaggingapi.UntagResourcesOutput, error) {
	f.untagCalls = append(f.untagCalls, params)
	if f.untagErr != nil {
		return nil, f.untagErr
	}
	if f.untagOut != nil {
		return f.untagOut, nil
	}
	return &resourcegroupstaggingapi.UntagResourcesOutput{}, nil
}

// allTableNames collects every table name referenced across a fake's
// recorded calls, for asserting none of them is the old hardcoded
// "object_metadata".
func (f *fakeMigrateDynamoClient) allTableNames() []string {
	var names []string
	names = append(names, f.createTableCalls...)
	names = append(names, f.describeTableCalls...)
	names = append(names, f.deleteTableCalls...)
	return names
}

// TestMigrationLifecycleUsesConfiguredTable covers the "Custom table
// lifecycle" scenario: init and down with a configured table name must
// target that table for every operation and never the old hardcoded
// "object_metadata" name.
func TestMigrationLifecycleUsesConfiguredTable(t *testing.T) {
	const table = "tenant-objects"
	const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/tenant-objects"

	client := &fakeMigrateDynamoClient{describeTableTables: map[string]string{}}
	tagging := &fakeTaggingClient{}
	d := &DynamoDb{Client: client, TaggingClient: tagging}

	if err := d.MigrateDb(context.Background(), table); err != nil {
		t.Fatalf("MigrateDb: %v", err)
	}

	for _, name := range client.allTableNames() {
		if name == "object_metadata" {
			t.Fatalf("migration operation used hardcoded table name %q, want only %q", name, table)
		}
		if name != table {
			t.Errorf("migration operation targeted %q, want %q", name, table)
		}
	}
	if len(client.createTableCalls) != 1 {
		t.Errorf("CreateTable called %d times, want 1", len(client.createTableCalls))
	}
	if len(tagging.tagCalls) != 1 || len(tagging.tagCalls[0].ResourceARNList) != 1 || tagging.tagCalls[0].ResourceARNList[0] != arn {
		t.Fatalf("TagResources calls = %+v, want exactly one call tagging %q", tagging.tagCalls, arn)
	}

	// Record the tag so isMigrationApplied (called again inside
	// MigrateDown) reports the migration as applied.
	client.listTagsPages = map[string][]tagPage{
		arn: {{tags: []dynamodbtypes.Tag{
			{Key: aws.String("Migration"), Value: aws.String(migrate.ObjectMetadataVersion)},
		}}},
	}

	if err := d.MigrateDown(context.Background(), table); err != nil {
		t.Fatalf("MigrateDown: %v", err)
	}
	for _, name := range client.allTableNames() {
		if name == "object_metadata" {
			t.Fatalf("rollback operation used hardcoded table name %q, want only %q", name, table)
		}
	}
	if len(client.deleteTableCalls) != 1 || client.deleteTableCalls[0] != table {
		t.Errorf("DeleteTable calls = %v, want exactly one call for %q", client.deleteTableCalls, table)
	}
	if len(tagging.untagCalls) != 1 || tagging.untagCalls[0].ResourceARNList[0] != arn {
		t.Fatalf("UntagResources calls = %+v, want exactly one call untagging %q", tagging.untagCalls, arn)
	}
}
