package db

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// dynamoDBAPI is the subset of *dynamodb.Client MetadataRepository
// calls, narrowed to a consumer-defined interface (matching the style
// elsewhere in this codebase) so pagination and the other operations
// here can be unit tested against a fake client instead of a real
// table.
type dynamoDBAPI interface {
	PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	Query(ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	DeleteItem(ctx context.Context, params *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
}

// MetadataRepository manages DynamoDB interactions for ObjectMetadata.
type MetadataRepository struct {
	client    dynamoDBAPI
	tableName string
}

// NewMetadataRepository initializes a new MetadataRepository.
func NewMetadataRepository(client dynamoDBAPI, tableName string) MetadataRepository {
	return MetadataRepository{
		client:    client,
		tableName: tableName,
	}
}

// CreateMetadata stores object metadata in DynamoDB.
func (repo *MetadataRepository) CreateMetadata(ctx context.Context, metadata domain.ObjectMetadata) (domain.ObjectMetadata, error) {
	metadataMap, err := attributevalue.MarshalMap(metadata)
	if err != nil {
		return domain.ObjectMetadata{}, fmt.Errorf("failed to marshal metadata: %w", err)
	}

	input := &dynamodb.PutItemInput{
		TableName: aws.String(repo.tableName),
		Item:      metadataMap,
	}

	if _, err := repo.client.PutItem(ctx, input); err != nil {
		return domain.ObjectMetadata{}, fmt.Errorf("failed to create metadata: %w", err)
	}

	return metadata, nil
}

// GetMetadata retrieves object metadata by prefix and filename, using
// a strongly consistent read: once a write to this key succeeds, this
// call is guaranteed to observe it or a later completed write, rather
// than a stale eventually-consistent replica - load-bearing for a
// sequential overwrite or delete that immediately follows a successful
// write to the same key (see internal/service's upload and delete
// paths, the only callers of this method). This does not imply
// conditional mutation or coordination between concurrent writers; see
// the metadata delta's deferred items for that.
func (repo *MetadataRepository) GetMetadata(ctx context.Context, prefix, fileName string) (domain.ObjectMetadata, error) {
	input := &dynamodb.GetItemInput{
		TableName: aws.String(repo.tableName),
		Key: map[string]types.AttributeValue{
			"prefix":    &types.AttributeValueMemberS{Value: prefix},
			"file_name": &types.AttributeValueMemberS{Value: fileName},
		},
		ConsistentRead: aws.Bool(true),
	}

	result, err := repo.client.GetItem(ctx, input)
	if err != nil {
		return domain.ObjectMetadata{}, fmt.Errorf("failed to get metadata: %w", err)
	}

	if result.Item == nil {
		return domain.ObjectMetadata{}, zerrors.ErrMetadataNotFound
	}

	var metadata domain.ObjectMetadata
	if err := attributevalue.UnmarshalMap(result.Item, &metadata); err != nil {
		return domain.ObjectMetadata{}, fmt.Errorf("failed to unmarshal metadata: %w", err)
	}

	return metadata, nil
}

// ListMetadataByPrefix retrieves all object metadata within a specific
// prefix (directory), following LastEvaluatedKey until every page has
// been read - a single Query page is capped at 1 MB, which a large
// enough prefix can exceed, silently truncating the listing if not
// followed.
func (repo *MetadataRepository) ListMetadataByPrefix(ctx context.Context, prefix string) ([]domain.ObjectMetadata, error) {
	var metadataList []domain.ObjectMetadata
	var lastKey map[string]types.AttributeValue
	for {
		input := &dynamodb.QueryInput{
			TableName:              aws.String(repo.tableName),
			KeyConditionExpression: aws.String("#prefix = :prefix"),
			ExpressionAttributeNames: map[string]string{
				"#prefix": "prefix",
			},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":prefix": &types.AttributeValueMemberS{Value: prefix},
			},
			ExclusiveStartKey: lastKey,
		}

		result, err := repo.client.Query(ctx, input)
		if err != nil {
			return nil, fmt.Errorf("failed to query metadata by prefix: %w", err)
		}

		for _, item := range result.Items {
			var metadata domain.ObjectMetadata
			if err := attributevalue.UnmarshalMap(item, &metadata); err != nil {
				return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
			}
			metadataList = append(metadataList, metadata)
		}

		if len(result.LastEvaluatedKey) == 0 {
			break
		}
		lastKey = result.LastEvaluatedKey
	}

	return metadataList, nil
}

// DeleteMetadata removes object metadata by prefix and filename.
func (repo *MetadataRepository) DeleteMetadata(ctx context.Context, prefix, fileName string) error {
	input := &dynamodb.DeleteItemInput{
		TableName: aws.String(repo.tableName),
		Key: map[string]types.AttributeValue{
			"prefix":    &types.AttributeValueMemberS{Value: prefix},
			"file_name": &types.AttributeValueMemberS{Value: fileName},
		},
	}

	if _, err := repo.client.DeleteItem(ctx, input); err != nil {
		return fmt.Errorf("failed to delete metadata: %w", err)
	}
	return nil
}
