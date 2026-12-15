package migrate

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const (
	ObjectMetadataVersion = "20250731000000_object_metadata_table"
)

// DynamoDBClient is the subset of *dynamodb.Client this migration
// needs, narrowed to a consumer-defined interface so it can be run
// against a fake client in tests. dynamodb.NewTableExistsWaiter
// accepts any type with DescribeTable, so this interface also
// satisfies the waiter.
type DynamoDBClient interface {
	CreateTable(ctx context.Context, params *dynamodb.CreateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DescribeTable(ctx context.Context, params *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	DeleteTable(ctx context.Context, params *dynamodb.DeleteTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
}

// CreateObjectMetadataTable creates the configured metadata table. The
// table name is supplied by the caller (CLI wiring, keyed off
// cfg.DynamoDBTable) rather than hardcoded, so init/down always target
// the table the rest of the application actually reads and writes.
type CreateObjectMetadataTable struct {
	tableName string
}

// NewCreateObjectMetadataTable builds the migration for the given
// table name.
func NewCreateObjectMetadataTable(tableName string) *CreateObjectMetadataTable {
	return &CreateObjectMetadataTable{tableName: tableName}
}

func (m *CreateObjectMetadataTable) Version() string {
	return ObjectMetadataVersion
}

func (m *CreateObjectMetadataTable) TableName() string {
	return m.tableName
}

func (m *CreateObjectMetadataTable) Up(ctx context.Context, client DynamoDBClient) error {
	input := &dynamodb.CreateTableInput{
		AttributeDefinitions: []types.AttributeDefinition{
			{
				AttributeName: aws.String("prefix"),
				AttributeType: types.ScalarAttributeTypeS,
			},
			{
				AttributeName: aws.String("file_name"),
				AttributeType: types.ScalarAttributeTypeS,
			},
		},
		KeySchema: []types.KeySchemaElement{
			{
				AttributeName: aws.String("prefix"),
				KeyType:       types.KeyTypeHash, // Partition Key
			},
			{
				AttributeName: aws.String("file_name"),
				KeyType:       types.KeyTypeRange, // Sort Key
			},
		},
		TableName:   aws.String(m.tableName),
		BillingMode: types.BillingModePayPerRequest, // On-demand billing for variable workloads
		Tags: []types.Tag{
			{
				Key:   aws.String("Purpose"),
				Value: aws.String("ErasureCodingMetadata"),
			},
			{
				Key:   aws.String("Environment"),
				Value: aws.String("Development"),
			},
		},
	}

	// Create the table
	_, err := client.CreateTable(ctx, input)
	if err != nil {
		return err
	}

	// Wait for table to become active
	waiter := dynamodb.NewTableExistsWaiter(client)
	err = waiter.Wait(ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(m.tableName),
	}, 5*time.Minute)

	return err
}

func (m *CreateObjectMetadataTable) Down(ctx context.Context, client DynamoDBClient) error {
	input := &dynamodb.DeleteTableInput{
		TableName: aws.String(m.tableName),
	}

	_, err := client.DeleteTable(ctx, input)
	return err
}
