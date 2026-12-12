package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof" // registered on http.DefaultServeMux; served only if maybeStartPprof starts a listener
	"os"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/logging"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

// maybeStartPprof starts the net/http/pprof debug server only when
// ZSTORE_PPROF_ADDR is set, for profiling a specific run (for example
// "go tool pprof http://$ZSTORE_PPROF_ADDR/debug/pprof/heap"). No server
// runs by default.
func maybeStartPprof() {
	addr := os.Getenv("ZSTORE_PPROF_ADDR")
	if addr == "" {
		return
	}
	go func() {
		log.Warnf("ZSTORE_PPROF_ADDR set: pprof debug server listening on %s", addr)
		if err := http.ListenAndServe(addr, nil); err != nil {
			log.Warnf("pprof server error: %v", err)
		}
	}()
}

var (
	cfg            *config.Config
	fileService    *service.FileService
	rawFileService *service.RawFileService
	configPath     string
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
	rootCmd.PersistentFlags().String("upload-part-size", "5MB", "S3 multipart upload part size for the version-2 upload path (minimum 5MB)")
	rootCmd.PersistentFlags().Int("upload-concurrency", 3, "S3 multipart upload concurrency (parts in flight per shard) for the version-2 upload path")
	rootCmd.PersistentFlags().String("placement-strategy", placement.RoundRobinStrategy, fmt.Sprintf("placement strategy for new version-2 uploads (valid: %s)", strings.Join(placement.Strategies(), ", ")))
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
		for key, bucket := range cfg.Buckets {
			fmt.Printf("  %s:\n", key)
			fmt.Printf("    Name: %s\n", bucket.BucketName)
			fmt.Printf("    Platform: %s\n", bucket.Platform)
			fmt.Printf("    Region: %s\n", bucket.Region)
		}
	},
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
		fmt.Printf("Failed to connect to the database: %v\n", err)
		return
	}

	if err := dynamoDb.MigrateDb(context.Background()); err != nil {
		fmt.Printf("Failed to migrate the database: %v\n", err)
		return
	}

	fmt.Println("Database initialized and migrated successfully")
}

// runDownCommand handles database migration rollback
func runDownCommand(cmd *cobra.Command, args []string) {
	dynamoDb, err := db.NewDatabase(cfg.AwsConfig)
	if err != nil {
		fmt.Printf("Failed to connect to the database: %v\n", err)
		return
	}

	if err := dynamoDb.MigrateDown(context.Background()); err != nil {
		fmt.Printf("Failed to roll back migrations: %v\n", err)
		return
	}

	fmt.Println("Database migrations rolled back successfully")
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
	placer, err := initRepositories(cfg.PlacementStrategy, cfg.AwsConfig, cfg.GcsClient, cfg.Buckets, cfg.UploadPartSize, cfg.UploadConcurrency)
	if err != nil {
		log.Fatalf("Error configuring placement strategy: %v", err)
	}
	metadataRepository := db.NewMetadataRepository(dynamoDb.Client, cfg.DynamoDBTable)

	// Create repository factory for raw file service
	factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)

	fileService = service.NewFileService(placer, &metadataRepository, cfg.PlacementStrategy)
	rawFileService = service.NewRawFileService(factory)
}

// initRepositories builds the configured placement strategy (failing fast
// on an unknown name, listing the valid ones) and registers it with every
// configured bucket. uploadPartSize and uploadConcurrency tune every S3
// repository's multipart uploader (used by the version-2 upload path)
// once, here, before any repository is registered with the placer or
// handed to a FileService - not from inside the service layer, since
// repositories are shared, long-lived objects and retuning one in place
// while a concurrent caller might be using it would race.
func initRepositories(strategyName string, awsConfig aws.Config, gcsClient *storage.Client, buckets map[string]config.BucketConfig, uploadPartSize int64, uploadConcurrency int) (placement.Placer, error) {
	placer, err := placement.New(strategyName)
	if err != nil {
		return nil, err
	}

	// Create factory that can build S3 and GCS repositories
	factory := objectstore.NewObjectRepositoryFactory(awsConfig, gcsClient)

	// Register each configured bucket with the placer
	for bucketKey, bucketConfig := range buckets {
		repo := createRepository(factory, bucketKey, bucketConfig, uploadPartSize, uploadConcurrency)
		if repo != nil {
			// Add repository to placement system
			placer.RegisterBucket(bucketKey, repo)
		}
	}

	return placer, nil
}

// createRepository creates a single repository from bucket configuration.
func createRepository(factory *objectstore.ObjectRepositoryFactory, bucketKey string, bucketConfig config.BucketConfig, uploadPartSize int64, uploadConcurrency int) objectstore.ObjectRepository {
	// Convert config format to factory format
	repoConfig := objectstore.BucketConfig{
		Name:   bucketConfig.BucketName,
		Type:   objectstore.RepositoryType(bucketConfig.Platform), // "s3" or "gcs"
		Region: bucketConfig.Region,
	}

	// Use factory to create appropriate repository (S3 or GCS)
	repo, err := factory.CreateRepository(repoConfig)
	if err != nil {
		// Log warning but continue with other buckets
		log.Warnf("Failed to create repository for bucket %s: %v", bucketKey, err)
		return nil
	}

	if s3repo, ok := repo.(*objectstore.S3ObjectRepository); ok {
		s3repo.SetUploadTuning(uploadPartSize, uploadConcurrency)
	}

	return repo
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
	maybeStartPprof()
	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}
