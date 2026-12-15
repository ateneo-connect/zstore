package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	taggingtypes "github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi/types"
	log "github.com/sirupsen/logrus"
	"github.com/zzenonn/zstore/internal/repository/migrate"
)

type Migration interface {
	Up(ctx context.Context, client migrate.DynamoDBClient) error
	Down(ctx context.Context, client migrate.DynamoDBClient) error
	Version() string
	TableName() string
}

// buildMigrations returns the migration list for the configured
// metadata table name, so every table operation - creation, the
// existence waiter, tagging, and deletion - targets the table the rest
// of the application actually reads and writes instead of a hardcoded
// name.
func buildMigrations(tableName string) []Migration {
	return []Migration{
		migrate.NewCreateObjectMetadataTable(tableName),
	}
}

func (d *DynamoDb) MigrateDb(ctx context.Context, tableName string) error {
	log.Info("migrating database")

	for _, migration := range buildMigrations(tableName) {
		// Check if migration was already applied
		if applied, err := d.isMigrationApplied(ctx, migration.TableName(), migration.Version()); err != nil {
			return fmt.Errorf("could not check migration status: %w", err)
		} else if applied {
			log.Infof("skipping migration %s: already applied", migration.Version())
			continue
		}

		// Apply migration
		if err := migration.Up(ctx, d.Client); err != nil {
			return fmt.Errorf("could not apply migration %s: %w", migration.Version(), err)
		}

		// Record migration using tags
		if err := d.recordMigration(ctx, migration.Version(), migration.TableName()); err != nil {
			return fmt.Errorf("could not record migration %s: %w", migration.Version(), err)
		}

		log.Infof("successfully applied migration %s", migration.Version())
	}

	log.Info("successfully migrated the database")
	return nil
}

func (d *DynamoDb) MigrateDown(ctx context.Context, tableName string) error {
	log.Info("rolling back database migrations")

	migrations := buildMigrations(tableName)
	// Iterate migrations from bottom up (reverse order)
	for i := len(migrations) - 1; i >= 0; i-- {
		migration := migrations[i]
		// Check if migration was applied
		if applied, err := d.isMigrationApplied(ctx, migration.TableName(), migration.Version()); err != nil {
			return fmt.Errorf("could not check migration status: %w", err)
		} else if !applied {
			log.Infof("skipping rollback %s: not applied", migration.Version())
			continue
		}

		// Remove the migration record before Down, so a successful
		// rollback never leaves a stale tag on a table it then deletes,
		// and so Down never has to describe/untag an already-deleted
		// table.
		if err := d.removeMigrationRecord(ctx, migration.TableName()); err != nil {
			return fmt.Errorf("could not remove migration record %s: %w", migration.Version(), err)
		}

		// Apply down migration
		if err := migration.Down(ctx, d.Client); err != nil {
			return fmt.Errorf("could not rollback migration %s: %w", migration.Version(), err)
		}

		log.Infof("successfully rolled back migration %s", migration.Version())
	}

	log.Info("successfully rolled back database migrations")
	return nil
}

// isMigrationApplied reports whether the given version is recorded on
// the configured table: it describes that exact table and pages
// through its tags via ListTagsOfResource, rather than searching every
// tagged resource in the account, so another table carrying the same
// version tag is never mistaken for this one's state. A missing table
// means unapplied; any other describe/list failure propagates.
func (d *DynamoDb) isMigrationApplied(ctx context.Context, tableName, version string) (bool, error) {
	arn, ok, err := d.describeTableArn(ctx, tableName)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}

	var token *string
	for {
		out, err := d.Client.ListTagsOfResource(ctx, &dynamodb.ListTagsOfResourceInput{
			ResourceArn: aws.String(arn),
			NextToken:   token,
		})
		if err != nil {
			return false, fmt.Errorf("failed to list tags for %s: %w", arn, err)
		}
		for _, tag := range out.Tags {
			if aws.ToString(tag.Key) == "Migration" && aws.ToString(tag.Value) == version {
				return true, nil
			}
		}
		if out.NextToken == nil || *out.NextToken == "" {
			return false, nil
		}
		token = out.NextToken
	}
}

// describeTableArn describes tableName and returns its ARN. A
// ResourceNotFoundException is reported as (false, nil); any other
// error propagates.
func (d *DynamoDb) describeTableArn(ctx context.Context, tableName string) (string, bool, error) {
	out, err := d.Client.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(tableName),
	})
	if err != nil {
		var nf *dynamodbtypes.ResourceNotFoundException
		if errors.As(err, &nf) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("failed to describe table %s: %w", tableName, err)
	}
	return aws.ToString(out.Table.TableArn), true, nil
}

// checkFailedResources turns a nonempty TagResources/UntagResources
// FailedResourcesMap into an error even when the SDK call itself
// reported no top-level error - the API can return 200 OK while
// individual resources failed.
func checkFailedResources(failed map[string]taggingtypes.FailureInfo) error {
	for arn, info := range failed {
		return fmt.Errorf("resource %s: %s (code %s, status %d)", arn, aws.ToString(info.ErrorMessage), info.ErrorCode, info.StatusCode)
	}
	return nil
}

func (d *DynamoDb) recordMigration(ctx context.Context, version string, tableName string) error {
	arn, ok, err := d.describeTableArn(ctx, tableName)
	if err != nil {
		return fmt.Errorf("failed to get table ARN: %w", err)
	}
	if !ok {
		return fmt.Errorf("failed to get table ARN: table %s does not exist", tableName)
	}

	// Tag the table
	input := &resourcegroupstaggingapi.TagResourcesInput{
		ResourceARNList: []string{arn},
		Tags: map[string]string{
			"Migration":  version,
			"MigratedAt": time.Now().UTC().Format(time.RFC3339),
		},
	}

	out, err := d.TaggingClient.TagResources(ctx, input)
	if err != nil {
		return fmt.Errorf("failed to tag resource: %w", err)
	}
	if err := checkFailedResources(out.FailedResourcesMap); err != nil {
		return fmt.Errorf("failed to tag resource %s: %w", arn, err)
	}

	return nil
}

func (d *DynamoDb) removeMigrationRecord(ctx context.Context, tableName string) error {
	arn, ok, err := d.describeTableArn(ctx, tableName)
	if err != nil {
		return fmt.Errorf("failed to get table ARN: %w", err)
	}
	if !ok {
		return fmt.Errorf("failed to get table ARN: table %s does not exist", tableName)
	}

	// Remove migration tags
	input := &resourcegroupstaggingapi.UntagResourcesInput{
		ResourceARNList: []string{arn},
		TagKeys:         []string{"Migration", "MigratedAt"},
	}

	out, err := d.TaggingClient.UntagResources(ctx, input)
	if err != nil {
		return fmt.Errorf("failed to untag resource: %w", err)
	}
	if err := checkFailedResources(out.FailedResourcesMap); err != nil {
		return fmt.Errorf("failed to untag resource %s: %w", arn, err)
	}

	return nil
}
