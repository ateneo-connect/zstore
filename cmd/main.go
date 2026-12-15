package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	"github.com/zzenonn/zstore/internal/config"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/logging"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

var (
	cfg            *config.Config
	bucketRegistry *placement.BucketRegistry
	fileService    *service.FileService
	rawFileService *service.RawFileService
	configPath     string

	// placementErr holds an unknown --placement-strategy error from
	// initConfig, deferred rather than fatal there: init, down and
	// debug don't need a working bucket registry and must still run.
	// requireBuckets reports it for the commands that do.
	placementErr error

	// rootCtx is cancelled on SIGINT or SIGTERM (see main) and used by
	// every command instead of context.Background(), so Ctrl-C actually
	// cancels an in-flight upload or download - which then cleans up
	// after itself (shards, S3 multipart uploads, the download's
	// .partial file) - rather than leaving the process to be killed
	// outright. A best-effort cleanup step that must survive the
	// cancellation that triggered it (the upload CLI's WaitForCleanup
	// call) still derives its own context from context.Background(), not
	// this one.
	rootCtx context.Context
)

var rootCmd = &cobra.Command{
	Use:   "zstore",
	Short: "CLI application for user and file management",
	Long:  "A CLI application built with Cobra for managing users and file operations",
}

func init() {
	cobra.OnInitialize(initConfig)
	setupFlags()
}

// setupFlags defines CLI flags
func setupFlags() {
	rootCmd.PersistentFlags().StringVar(&configPath, "config", "", "config file path (default is ./config.yaml)")
	rootCmd.PersistentFlags().String("log-level", "info", "log level (debug, info, warn, error)")
	rootCmd.PersistentFlags().String("dynamodb-table", "default-table", "DynamoDB table name")
	rootCmd.PersistentFlags().String("placement-strategy", placement.RoundRobinStrategy, fmt.Sprintf("placement strategy for new uploads (valid: %s)", strings.Join(placement.Strategies(), ", ")))
}

var initCmd = &cobra.Command{
	Use:   "init",
	Short: "Initialize and migrate the database",
	Run:   runInitCommand,
}

var debugCmd = &cobra.Command{
	Use:   "debug",
	Short: "Show configuration for debugging",
	Run: func(cmd *cobra.Command, args []string) {
		fmt.Printf("Configuration:\n")
		fmt.Printf("  Log Level: %s\n", cfg.LogLevel)
		fmt.Printf("  DynamoDB Table: %s\n", cfg.DynamoDBTable)
		fmt.Printf("  DynamoDB Region: %s\n", cfg.DynamoDBRegion)
		fmt.Printf("  Placement Strategy: %s\n", cfg.PlacementStrategy)
		fmt.Printf("\nBuckets:\n")

		factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)
		available, total := 0, len(cfg.Buckets)
		for key, bucket := range cfg.Buckets {
			fmt.Printf("  %s:\n", key)
			fmt.Printf("    Name: %s\n", bucket.BucketName)
			fmt.Printf("    Platform: %s\n", bucket.Platform)
			fmt.Printf("    Region: %s\n", bucket.Region)
			if _, err := createRepository(factory, key, bucket); err != nil {
				fmt.Printf("    Status: FAILED: %v\n", err)
				continue
			}
			fmt.Printf("    Status: ok\n")
			available++
		}
		fmt.Printf("\n%d of %d configured bucket(s) available.\n", available, total)
		if available == 0 {
			fmt.Printf("%v\n", zerrors.ErrNoBucketsConfigured)
		}
		if debugExitCode(available, total) != 0 {
			os.Exit(debugExitCode(available, total))
		}
	},
}

// debugExitCode reports the exit code debug should use: non-zero when
// any configured bucket - not just all of them - is unavailable, so a
// partially broken config fails a scripted check instead of silently
// exiting 0.
func debugExitCode(available, total int) int {
	if available < total {
		return 1
	}
	return 0
}

var downCmd = &cobra.Command{
	Use:   "down",
	Short: "Roll back database migrations",
	Run:   runDownCommand,
}

// runInitCommand handles database initialization
func runInitCommand(cmd *cobra.Command, args []string) {
	dynamoDb, err := db.NewDatabase(cfg.AwsConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to connect to the database: %v\n", err)
		os.Exit(1)
	}

	if err := runInit(rootCtx, cfg, dynamoDb); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to migrate the database: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Database initialized and migrated successfully")
}

// runInit migrates cfg.DynamoDBTable up on dynamoDb - factored out of
// runInitCommand, which builds dynamoDb from real AWS credentials, so
// a test can drive the same wiring, reading the table name from cfg
// itself, with an injected fake client instead (see
// cmd/migrate_test.go).
func runInit(ctx context.Context, cfg *config.Config, dynamoDb *db.DynamoDb) error {
	return dynamoDb.MigrateDb(ctx, cfg.DynamoDBTable)
}

// runDownCommand handles database migration rollback
func runDownCommand(cmd *cobra.Command, args []string) {
	dynamoDb, err := db.NewDatabase(cfg.AwsConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to connect to the database: %v\n", err)
		os.Exit(1)
	}

	if err := runDown(rootCtx, cfg, dynamoDb); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to roll back migrations: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Database migrations rolled back successfully")
}

// runDown rolls back cfg.DynamoDBTable's migrations on dynamoDb -
// factored out of runDownCommand for the same reason as runInit above.
func runDown(ctx context.Context, cfg *config.Config, dynamoDb *db.DynamoDb) error {
	return dynamoDb.MigrateDown(ctx, cfg.DynamoDBTable)
}

func initConfig() {
	var err error
	cfg, err = config.LoadConfig(configPath, rootCmd)
	if err != nil {
		log.Fatalf("Error loading configuration: %v", err)
	}

	logging.InitLogger(cfg)

	dynamoDb, err := db.NewDatabase(cfg.AwsConfig)
	if err != nil {
		log.Fatalf("Failed to connect to the database: %v", err)
	}

	// An unknown --placement-strategy is deferred, not fatal here: init,
	// down and debug don't need a working bucket registry and must still
	// run. requireBuckets reports placementErr for the commands that do.
	var unavailableBuckets []string
	bucketRegistry, unavailableBuckets, placementErr = initRepositories(cfg.PlacementStrategy, cfg.AwsConfig, cfg.GcsClient, cfg.Buckets)

	metadataRepository := newMetadataRepository(cfg, dynamoDb)

	// Create repository factory for raw file service
	factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)

	if placementErr == nil {
		fileService = service.NewFileService(bucketRegistry, &metadataRepository, cfg.PlacementStrategy)
		// A bucket that failed to build still reduces upload durability
		// even though download and delete only need the buckets a given
		// object's shards actually live on - see UploadFile's own check.
		fileService.SetUnavailableBuckets(unavailableBuckets)
	}
	rawFileService = service.NewRawFileService(factory)
}

// newMetadataRepository builds the metadata repository for
// cfg.DynamoDBTable on dynamoDb - factored out of initConfig so a test
// can drive the same wiring, reading the table name from cfg itself,
// with an injected fake client (see cmd/migrate_test.go).
func newMetadataRepository(cfg *config.Config, dynamoDb *db.DynamoDb) db.MetadataRepository {
	return db.NewMetadataRepository(dynamoDb.Client, cfg.DynamoDBTable)
}

// initRepositories validates the configured placement strategy name
// (failing fast on an unknown one, listing the valid ones - see
// placement.New), builds a BucketRegistry, registers every configured
// bucket that built successfully, and names every one that didn't.
func initRepositories(strategyName string, awsConfig aws.Config, gcsClient *storage.Client, buckets map[string]config.BucketConfig) (*placement.BucketRegistry, []string, error) {
	if _, err := placement.New(strategyName); err != nil {
		return nil, nil, err
	}

	registry := placement.NewBucketRegistry()

	// Create factory that can build S3 and GCS repositories
	factory := objectstore.NewObjectRepositoryFactory(awsConfig, gcsClient)

	// Register each configured bucket with the registry
	var unavailable []string
	for bucketKey, bucketConfig := range buckets {
		repo, err := createRepository(factory, bucketKey, bucketConfig)
		if err != nil {
			// Log a warning but continue with other buckets.
			log.Warnf("Failed to create repository for bucket %s: %v", bucketKey, err)
			unavailable = append(unavailable, bucketKey)
			continue
		}
		registry.RegisterBucket(bucketKey, repo)
	}
	sort.Strings(unavailable)

	return registry, unavailable, nil
}

// createRepository creates a single repository from bucket configuration.
func createRepository(factory *objectstore.ObjectRepositoryFactory, bucketKey string, bucketConfig config.BucketConfig) (objectstore.ObjectRepository, error) {
	// Convert config format to factory format
	repoConfig := objectstore.BucketConfig{
		Name:   bucketConfig.BucketName,
		Type:   objectstore.RepositoryType(bucketConfig.Platform), // "s3" or "gcs"
		Region: bucketConfig.Region,
	}

	// Use factory to create appropriate repository (S3 or GCS)
	return factory.CreateRepository(repoConfig)
}

// requireBuckets exits with a clear error if no bucket is currently
// usable, for the commands (upload, download, delete, list) that need
// fileService to actually place or find shards. init, down and debug do
// not call this and work regardless.
func requireBuckets() {
	if err := bucketsError(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

// bucketsError returns the error upload, download, delete and list
// should fail with before using fileService, or nil if at least one
// bucket is usable. A deferred placement-strategy error (placementErr,
// set by initConfig instead of calling log.Fatalf there, so init, down
// and debug still run) takes priority: it explains why no buckets could
// even be attempted.
func bucketsError() error {
	if placementErr != nil {
		return placementErr
	}
	if bucketRegistry == nil || len(bucketRegistry.ListBuckets()) == 0 {
		return zerrors.ErrNoBucketsConfigured
	}
	return nil
}

func init() {
	addCommands()
}

// addCommands registers subcommands
func addCommands() {
	rootCmd.AddCommand(initCmd)
	rootCmd.AddCommand(downCmd)
	rootCmd.AddCommand(debugCmd)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	rootCtx = ctx

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
