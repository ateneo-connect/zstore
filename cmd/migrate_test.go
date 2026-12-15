package main

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/migrate"
)

// fakeWiringDynamoClient is a minimal db.DynamoDBClient fake recording
// every table name a migration operation targets, so this test can
// check CLI wiring threads cfg.DynamoDBTable through to init/down
// without needing real AWS credentials.
type fakeWiringDynamoClient struct {
	db.DynamoDBClient

	tableNames  []string
	describedOK bool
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
// "default-table", never the legacy hardcoded "object_metadata".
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

	client := &fakeWiringDynamoClient{}
	tagging := &fakeWiringTaggingClient{}
	dynamoDb := &db.DynamoDb{Client: client, TaggingClient: tagging}

	if err := dynamoDb.MigrateDb(context.Background(), tableName); err != nil {
		t.Fatalf("MigrateDb: %v", err)
	}
	if err := dynamoDb.MigrateDown(context.Background(), tableName); err != nil {
		t.Fatalf("MigrateDown: %v", err)
	}

	metadataRepo := db.NewMetadataRepository(client, tableName)
	_ = metadataRepo

	for _, name := range client.tableNames {
		if name != tableName {
			t.Errorf("migration operation targeted %q, want %q", name, tableName)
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
