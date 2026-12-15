package db

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	log "github.com/sirupsen/logrus"
)

// dynamoDBMigrateAPI is the subset of *dynamodb.Client the migration
// runner needs, narrowed to a consumer-defined interface so migrations
// can be unit tested against a fake client instead of a real table.
// dynamodb.NewTableExistsWaiter accepts any type with DescribeTable, so
// this interface also satisfies the waiter.
type dynamoDBMigrateAPI interface {
	CreateTable(ctx context.Context, params *dynamodb.CreateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DescribeTable(ctx context.Context, params *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	DeleteTable(ctx context.Context, params *dynamodb.DeleteTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	ListTagsOfResource(ctx context.Context, params *dynamodb.ListTagsOfResourceInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error)
}

// taggingAPI is the subset of *resourcegroupstaggingapi.Client the
// migration runner needs to record and remove migration state.
type taggingAPI interface {
	TagResources(ctx context.Context, params *resourcegroupstaggingapi.TagResourcesInput, optFns ...func(*resourcegroupstaggingapi.Options)) (*resourcegroupstaggingapi.TagResourcesOutput, error)
	UntagResources(ctx context.Context, params *resourcegroupstaggingapi.UntagResourcesInput, optFns ...func(*resourcegroupstaggingapi.Options)) (*resourcegroupstaggingapi.UntagResourcesOutput, error)
}

// DynamoDBClient is the subset of *dynamodb.Client this package's
// database wiring needs across metadata and migration operations.
type DynamoDBClient interface {
	dynamoDBAPI
	dynamoDBMigrateAPI
}

// TaggingClient is the subset of *resourcegroupstaggingapi.Client the
// migration runner needs.
type TaggingClient interface {
	taggingAPI
}

type DynamoDb struct {
	Client        DynamoDBClient
	TaggingClient TaggingClient
}

func NewDatabase(awsConfig aws.Config) (*DynamoDb, error) {
	client := dynamodb.NewFromConfig(awsConfig)
	if client == nil {
		log.Fatal("Failed to create DynamoDB client")
	}

	taggingClient := resourcegroupstaggingapi.NewFromConfig(awsConfig)
	if taggingClient == nil {
		log.Fatal("Failed to create Resource Groups Tagging API client")
	}

	return &DynamoDb{
		Client:        client,
		TaggingClient: taggingClient,
	}, nil
}
