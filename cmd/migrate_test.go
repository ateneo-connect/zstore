package main

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/migrate"
)

// fakeWiringDynamoClient is a minimal db.DynamoDBClient fake recording
// every table name a migration or metadata operation targets, so this
// test can check CLI wiring threads cfg.DynamoDBTable through to
// init/down and to the metadata repository, without needing real AWS
// credentials.
type fakeWiringDynamoClient struct {
	db.DynamoDBClient

	tableNames  []string
	describedOK bool
	item        map[string]dynamodbtypes.AttributeValue
}

func (f *fakeWiringDynamoClient) CreateTable(ctx context.Context, params *dynamodb.CreateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	f.tableNames = append(f.tableNames, aws.ToString(params.TableName))
	f.describedOK = true
	return &dynamodb.CreateTableOutput{}, nil
}

func (f *fakeWiringDynamoClient) DescribeTable(ctx context.Context, params *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	name := aws.ToString(params.TableName)
	f.tableNames = append(f.tableNames, name)
	if !f.describedOK {
		return nil, &dynamodbtypes.ResourceNotFoundException{Message: aws.String("not found")}
	}
	return &dynamodb.DescribeTableOutput{
		Table: &dynamodbtypes.TableDescription{
			TableName:   aws.String(name),
			TableArn:    aws.String("arn:aws:dynamodb:us-east-1:123456789012:table/" + name),
			TableStatus: dynamodbtypes.TableStatusActive,
		},
	}, nil
}

func (f *fakeWiringDynamoClient) DeleteTable(ctx context.Context, params *dynamodb.DeleteTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	f.tableNames = append(f.tableNames, aws.ToString(params.TableName))
	return &dynamodb.DeleteTableOutput{}, nil
}

func (f *fakeWiringDynamoClient) ListTagsOfResource(ctx context.Context, params *dynamodb.ListTagsOfResourceInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error) {
	return &dynamodb.ListTagsOfResourceOutput{}, nil
}

func (f *fakeWiringDynamoClient) PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	f.tableNames = append(f.tableNames, aws.ToString(params.TableName))
	f.item = params.Item
	return &dynamodb.PutItemOutput{}, nil
}

func (f *fakeWiringDynamoClient) GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	f.tableNames = append(f.tableNames, aws.ToString(params.TableName))
	return &dynamodb.GetItemOutput{Item: f.item}, nil
}

type fakeWiringTaggingClient struct {
	db.TaggingClient
}

func (f *fakeWiringTaggingClient) TagResources(ctx context.Context, params *resourcegroupstaggingapi.TagResourcesInput, optFns ...func(*resourcegroupstaggingapi.Options)) (*resourcegroupstaggingapi.TagResourcesOutput, error) {
	return &resourcegroupstaggingapi.TagResourcesOutput{}, nil
}

func (f *fakeWiringTaggingClient) UntagResources(ctx context.Context, params *resourcegroupstaggingapi.UntagResourcesInput, optFns ...func(*resourcegroupstaggingapi.Options)) (*resourcegroupstaggingapi.UntagResourcesOutput, error) {
	return &resourcegroupstaggingapi.UntagResourcesOutput{}, nil
}

// TestMigrationWiringKeepsDefaultTable covers the "Default table
// lifecycle" scenario: when no --dynamodb-table override is supplied,
// both the registered flag default and the migration/metadata-
// repository wiring that consumes cfg.DynamoDBTable must target
// "default-table", never the legacy hardcoded "object_metadata". It
// builds a *config.Config exactly as initConfig would (no override
// present) and exercises runInit, runDown and newMetadataRepository -
// the same functions runInitCommand/runDownCommand/initConfig call
// after building their real db.DynamoDb, which read cfg.DynamoDBTable
// themselves - and a real MetadataRepository's GetItem/PutItem,
// rather than supplying the table name directly: a wiring mistake
// that hardcoded a table name anywhere in that CLI path would still
// show up here.
func TestMigrationWiringKeepsDefaultTable(t *testing.T) {
	flag := rootCmd.PersistentFlags().Lookup("dynamodb-table")
	if flag == nil {
		t.Fatal("--dynamodb-table flag not registered")
	}
	if flag.DefValue != "default-table" {
		t.Fatalf("--dynamodb-table default = %q, want %q", flag.DefValue, "default-table")
	}

	// cfg.DynamoDBTable with no override present - exactly what
	// initConfig and runInitCommand/runDownCommand use.
	tableName := flag.DefValue
	testCfg := &config.Config{DynamoDBTable: tableName}
	ctx := context.Background()

	client := &fakeWiringDynamoClient{}
	tagging := &fakeWiringTaggingClient{}
	dynamoDb := &db.DynamoDb{Client: client, TaggingClient: tagging}

	if err := runInit(ctx, testCfg, dynamoDb); err != nil {
		t.Fatalf("runInit: %v", err)
	}
	if err := runDown(ctx, testCfg, dynamoDb); err != nil {
		t.Fatalf("runDown: %v", err)
	}

	metadataRepo := newMetadataRepository(testCfg, dynamoDb)
	meta := domain.ObjectMetadata{
		Prefix: "unittest", FileName: "wiring.bin", FormatVersion: domain.FormatVersion,
		UploadID: "upid", OriginalSize: 1, FileSHA256: "sha", DataShards: 1, ParityShards: 1,
		BlockSize: 1, PlacementStrategy: "round-robin",
	}
	if _, err := metadataRepo.CreateMetadata(ctx, meta); err != nil {
		t.Fatalf("CreateMetadata: %v", err)
	}
	if _, err := metadataRepo.GetMetadata(ctx, meta.Prefix, meta.FileName); err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}

	for _, name := range client.tableNames {
		if name != tableName {
			t.Errorf("operation targeted %q, want %q", name, tableName)
		}
	}
	if len(client.tableNames) == 0 {
		t.Fatal("no table operations recorded")
	}

	// Also confirm the Migration interface's one implementation still
	// reports the configured table name, not a hardcoded one.
	m := migrate.NewCreateObjectMetadataTable(tableName)
	if got := m.TableName(); got != tableName {
		t.Errorf("CreateObjectMetadataTable.TableName() = %q, want %q", got, tableName)
	}
}
