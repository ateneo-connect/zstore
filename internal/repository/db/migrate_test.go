package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	taggingtypes "github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi/types"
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

// TestMigrationRecordTagsConfiguredTable covers "Record migration":
// once the table exists, recordMigration must describe it, tag its
// exact ARN with the version and an RFC3339 UTC MigratedAt timestamp.
func TestMigrationRecordTagsConfiguredTable(t *testing.T) {
	const table = "tenant-objects"
	const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/tenant-objects"
	client := &fakeMigrateDynamoClient{describeTableTables: map[string]string{table: arn}}
	tagging := &fakeTaggingClient{}
	d := &DynamoDb{Client: client, TaggingClient: tagging}

	if err := d.recordMigration(context.Background(), migrate.ObjectMetadataVersion, table); err != nil {
		t.Fatalf("recordMigration: %v", err)
	}
	if len(tagging.tagCalls) != 1 {
		t.Fatalf("TagResources calls = %d, want 1", len(tagging.tagCalls))
	}
	call := tagging.tagCalls[0]
	if len(call.ResourceARNList) != 1 || call.ResourceARNList[0] != arn {
		t.Fatalf("ResourceARNList = %v, want [%s]", call.ResourceARNList, arn)
	}
	if call.Tags["Migration"] != migrate.ObjectMetadataVersion {
		t.Errorf("Migration tag = %q, want %q", call.Tags["Migration"], migrate.ObjectMetadataVersion)
	}
	migratedAt, err := time.Parse(time.RFC3339, call.Tags["MigratedAt"])
	if err != nil {
		t.Fatalf("MigratedAt %q is not RFC3339: %v", call.Tags["MigratedAt"], err)
	}
	if migratedAt.Location() != time.UTC {
		t.Errorf("MigratedAt %q is not UTC", call.Tags["MigratedAt"])
	}
}

// TestMigrationRecordRejectsResourceFailureMap covers "Partial tagging
// failure": a nonempty FailedResourcesMap with no top-level TagResources
// error must still fail initialization, naming the failed resource.
func TestMigrationRecordRejectsResourceFailureMap(t *testing.T) {
	const table = "tenant-objects"
	const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/tenant-objects"
	client := &fakeMigrateDynamoClient{describeTableTables: map[string]string{table: arn}}
	tagging := &fakeTaggingClient{
		tagOut: &resourcegroupstaggingapi.TagResourcesOutput{
			FailedResourcesMap: map[string]taggingtypes.FailureInfo{
				arn: {ErrorCode: "InternalServiceException", ErrorMessage: aws.String("boom"), StatusCode: 500},
			},
		},
	}
	d := &DynamoDb{Client: client, TaggingClient: tagging}

	err := d.recordMigration(context.Background(), migrate.ObjectMetadataVersion, table)
	if err == nil {
		t.Fatal("recordMigration: expected an error for a nonempty FailedResourcesMap, got nil")
	}
	if !strings.Contains(err.Error(), arn) {
		t.Errorf("error %q does not name the failed resource ARN %q", err, arn)
	}
}

// TestMigrationRemovalRejectsResourceFailureMap covers "Partial
// untagging failure": a nonempty FailedResourcesMap from UntagResources
// must fail rollback before Down runs, naming the failed resource.
func TestMigrationRemovalRejectsResourceFailureMap(t *testing.T) {
	const table = "tenant-objects"
	const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/tenant-objects"
	client := &fakeMigrateDynamoClient{describeTableTables: map[string]string{table: arn}}
	tagging := &fakeTaggingClient{
		untagOut: &resourcegroupstaggingapi.UntagResourcesOutput{
			FailedResourcesMap: map[string]taggingtypes.FailureInfo{
				arn: {ErrorCode: "AccessDeniedException", ErrorMessage: aws.String("denied"), StatusCode: 403},
			},
		},
	}
	d := &DynamoDb{Client: client, TaggingClient: tagging}

	err := d.removeMigrationRecord(context.Background(), table)
	if err == nil {
		t.Fatal("removeMigrationRecord: expected an error for a nonempty FailedResourcesMap, got nil")
	}
	if !strings.Contains(err.Error(), arn) {
		t.Errorf("error %q does not name the failed resource ARN %q", err, arn)
	}
	if len(client.deleteTableCalls) != 0 {
		t.Errorf("DeleteTable was called despite a removal failure: %v", client.deleteTableCalls)
	}
}

// TestMigrationStateIgnoresOtherTables covers "Another table has the
// version": isMigrationApplied only ever requests the configured
// table's own ARN, so a tag living on any other resource cannot report
// this table as migrated.
func TestMigrationStateIgnoresOtherTables(t *testing.T) {
	const table = "tenant-objects"
	const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/tenant-objects"
	const otherArn = "arn:aws:dynamodb:us-east-1:123456789012:table/other-table"
	client := &fakeMigrateDynamoClient{
		describeTableTables: map[string]string{table: arn},
		listTagsPages: map[string][]tagPage{
			arn: {{tags: nil}},
			otherArn: {{tags: []dynamodbtypes.Tag{
				{Key: aws.String("Migration"), Value: aws.String(migrate.ObjectMetadataVersion)},
			}}},
		},
	}
	d := &DynamoDb{Client: client, TaggingClient: &fakeTaggingClient{}}

	applied, err := d.isMigrationApplied(context.Background(), table, migrate.ObjectMetadataVersion)
	if err != nil {
		t.Fatalf("isMigrationApplied: %v", err)
	}
	if applied {
		t.Error("isMigrationApplied() = true, want false: the matching tag belongs to a different table's ARN")
	}
	for _, requested := range client.listTagsCalls {
		if requested != arn {
			t.Errorf("ListTagsOfResource requested %q, want only the configured table's ARN %q", requested, arn)
		}
	}
}

// TestMigrationStateFollowsTableTagPages covers "Matching version on a
// later page": lookup must forward NextToken until it finds the
// version or pagination ends.
func TestMigrationStateFollowsTableTagPages(t *testing.T) {
	const table = "tenant-objects"
	const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/tenant-objects"
	client := &fakeMigrateDynamoClient{
		describeTableTables: map[string]string{table: arn},
		listTagsPages: map[string][]tagPage{
			arn: {
				{tags: []dynamodbtypes.Tag{{Key: aws.String("Purpose"), Value: aws.String("ErasureCodingMetadata")}}},
				{tags: []dynamodbtypes.Tag{{Key: aws.String("Migration"), Value: aws.String(migrate.ObjectMetadataVersion)}}},
			},
		},
	}
	d := &DynamoDb{Client: client, TaggingClient: &fakeTaggingClient{}}

	applied, err := d.isMigrationApplied(context.Background(), table, migrate.ObjectMetadataVersion)
	if err != nil {
		t.Fatalf("isMigrationApplied: %v", err)
	}
	if !applied {
		t.Error("isMigrationApplied() = false, want true: the version is on the second tag page")
	}
	if len(client.listTagsCalls) != 2 {
		t.Errorf("ListTagsOfResource called %d times, want exactly 2 (one per page)", len(client.listTagsCalls))
	}
}

// TestMigrationStateDistinguishesAbsenceFromFailure covers "Missing
// table or failed lookup": a ResourceNotFoundException from DescribeTable
// means unapplied, but any other describe or list failure propagates.
func TestMigrationStateDistinguishesAbsenceFromFailure(t *testing.T) {
	const table = "tenant-objects"

	t.Run("table absent", func(t *testing.T) {
		client := &fakeMigrateDynamoClient{describeTableTables: map[string]string{}}
		d := &DynamoDb{Client: client, TaggingClient: &fakeTaggingClient{}}

		applied, err := d.isMigrationApplied(context.Background(), table, migrate.ObjectMetadataVersion)
		if err != nil {
			t.Fatalf("isMigrationApplied: %v", err)
		}
		if applied {
			t.Error("isMigrationApplied() = true, want false for an absent table")
		}
	})

	t.Run("describe fails for another reason", func(t *testing.T) {
		client := &fakeMigrateDynamoClient{
			describeTableTables: map[string]string{},
			describeTableErr:    errors.New("throttled"),
		}
		d := &DynamoDb{Client: client, TaggingClient: &fakeTaggingClient{}}

		_, err := d.isMigrationApplied(context.Background(), table, migrate.ObjectMetadataVersion)
		if err == nil {
			t.Fatal("isMigrationApplied: expected an error for a non-ResourceNotFoundException describe failure, got nil")
		}
	})

	t.Run("list tags fails", func(t *testing.T) {
		const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/tenant-objects"
		client := &fakeMigrateDynamoClient{
			describeTableTables: map[string]string{table: arn},
			listTagsErr:         errors.New("throttled"),
		}
		d := &DynamoDb{Client: client, TaggingClient: &fakeTaggingClient{}}

		_, err := d.isMigrationApplied(context.Background(), table, migrate.ObjectMetadataVersion)
		if err == nil {
			t.Fatal("isMigrationApplied: expected an error when listing tags fails, got nil")
		}
	})
}
