package config

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"os"
	"time"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
)

// BucketConfig represents a storage bucket configuration
type BucketConfig struct {
	BucketName string `yaml:"bucket_name"`
	Platform   string `yaml:"platform"`
	Region     string `yaml:"region"` // Required for S3, optional for GCS
}

// Config holds the application configuration
type Config struct {
	LogLevel        string `yaml:"log_level"`
	ECDSAPrivateKey *ecdsa.PrivateKey
	ECDSAPublicKey  *ecdsa.PublicKey
	// AwsConfig: AWS SDK configuration for DynamoDB
	AwsConfig aws.Config
	// DynamoDBRegion: AWS region for DynamoDB table
	DynamoDBRegion string `yaml:"dynamodb_region"`
	// GcsClient: Google Cloud SDK uses individual service clients that
	// handle their own configuration internally via environment variables,
	// service account files, or metadata service. No shared config needed.
	GcsClient     *storage.Client
	DynamoDBTable string                  `yaml:"dynamodb_table"`
	Buckets       map[string]BucketConfig `yaml:"buckets"`
	// UploadPartSize and UploadConcurrency tune the S3 multipart uploader
	// used by the version-2 streaming upload path (see
	// internal/repository/objectstore.S3ObjectRepository.SetUploadTuning).
	UploadPartSize    int64 `yaml:"upload_part_size"`
	UploadConcurrency int   `yaml:"upload_concurrency"`
	// PlacementStrategy selects the placement algorithm (see
	// internal/placement.Strategies) new version-2 uploads use.
	PlacementStrategy string `yaml:"placement_strategy"`
	// ShardRetryAttempts is the maximum number of attempts (the first try
	// plus retries) for one shard's upload before the version-2 upload
	// path fails it.
	ShardRetryAttempts int `yaml:"shard_retry_attempts"`
	// CleanupTimeout bounds how long the version-2 upload path's
	// asynchronous best-effort cleanup (after a failed upload) is allowed
	// to run, and how long the CLI waits for it before exiting.
	CleanupTimeout time.Duration `yaml:"cleanup_timeout"`
	// BucketFailureLimit is how many read failures from one bucket a
	// single version-2 download tolerates before treating it as down for
	// the rest of that download.
	BucketFailureLimit int `yaml:"bucket_failure_limit"`
}

// LoadConfig loads configuration from config.yaml, environment variables, or CLI flags
// Priority: CLI flags > Environment variables > config.yaml > defaults
func LoadConfig(configPath string, rootCmd *cobra.Command) (*Config, error) {
	// Enable automatic environment variable reading first
	viper.AutomaticEnv()

	// Check for ZSTORE_CONFIG_PATH environment variable if no config path provided
	if configPath == "" {
		if envPath := viper.GetString("ZSTORE_CONFIG_PATH"); envPath != "" {
			configPath = envPath
		}
	}

	if err := setupViper(configPath, rootCmd); err != nil {
		return nil, err
	}

	awsConfig, dynamoDBRegion, err := loadAWSConfig()
	if err != nil {
		return nil, err
	}

	gcsClient, err := loadGCSClient()
	if err != nil {
		return nil, err
	}

	buckets := parseBuckets()

	uploadPartSize, err := ParseSize(viper.GetString("upload_part_size"))
	if err != nil || uploadPartSize <= 0 {
		uploadPartSize = 5 * 1024 * 1024
	}
	uploadConcurrency := viper.GetInt("upload_concurrency")
	if uploadConcurrency < 1 {
		uploadConcurrency = 1
	}

	shardRetryAttempts := viper.GetInt("shard_retry_attempts")
	if shardRetryAttempts < 1 {
		shardRetryAttempts = 1
	}
	bucketFailureLimit := viper.GetInt("bucket_failure_limit")
	if bucketFailureLimit < 1 {
		bucketFailureLimit = 1
	}
	cleanupTimeout, err := time.ParseDuration(viper.GetString("cleanup_timeout"))
	if err != nil || cleanupTimeout <= 0 {
		cleanupTimeout = 60 * time.Second
	}

	return &Config{
		LogLevel:           viper.GetString("log_level"),
		AwsConfig:          awsConfig,
		DynamoDBRegion:     dynamoDBRegion,
		GcsClient:          gcsClient,
		DynamoDBTable:      viper.GetString("dynamodb_table"),
		Buckets:            buckets,
		UploadPartSize:     uploadPartSize,
		UploadConcurrency:  uploadConcurrency,
		PlacementStrategy:  viper.GetString("placement_strategy"),
		ShardRetryAttempts: shardRetryAttempts,
		CleanupTimeout:     cleanupTimeout,
		BucketFailureLimit: bucketFailureLimit,
	}, nil
}

// setupViper configures Viper with defaults, paths, and bindings
func setupViper(configPath string, rootCmd *cobra.Command) error {
	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AddConfigPath(".")
	viper.AddConfigPath("./config")

	if configPath != "" {
		viper.SetConfigFile(configPath)
	}

	setDefaults()
	viper.AutomaticEnv()

	if err := viper.BindPFlags(rootCmd.PersistentFlags()); err != nil {
		return fmt.Errorf("failed to bind flags: %w", err)
	}

	if err := viper.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return fmt.Errorf("error reading config file: %w", err)
		}
	}

	return nil
}

// setDefaults sets default configuration values
func setDefaults() {
	viper.SetDefault("log_level", "info")
	viper.SetDefault("dynamodb_table", "default-table")
	viper.SetDefault("buckets", map[string]interface{}{
		"default-bucket": map[string]interface{}{
			"bucket_name": "default-bucket",
			"platform":    "s3",
		},
	})
	viper.SetDefault("upload_part_size", "5MB")
	// 3 was the fastest setting within ~5% of the quickest run that also
	// had the lowest peak RSS, measured on a 10 GiB upload at
	// --parallel-segments default (see feedback-striping-1.md item 3 and
	// the final report for the full 1/2/3/5 matrix).
	viper.SetDefault("upload_concurrency", 3)
	viper.SetDefault("placement_strategy", placement.RoundRobinStrategy)
	viper.SetDefault("shard_retry_attempts", 3)
	viper.SetDefault("cleanup_timeout", "60s")
	viper.SetDefault("bucket_failure_limit", 3)
}

// loadAWSConfig loads AWS SDK configuration for DynamoDB with explicit region handling
func loadAWSConfig() (aws.Config, string, error) {
	// Priority order for DynamoDB region configuration:
	// 1. config.yaml: dynamodb_region
	// 2. Environment: AWS_REGION
	// 3. Environment: AWS_DEFAULT_REGION
	// 4. Error if none found

	region := viper.GetString("dynamodb_region")
	if region == "" {
		region = os.Getenv("AWS_REGION")
	}
	if region == "" {
		region = os.Getenv("AWS_DEFAULT_REGION")
	}
	if region == "" {
		return aws.Config{}, "", errors.ErrAWSRegionNotConfigured
	}

	cfg, err := awsconfig.LoadDefaultConfig(
		context.Background(),
		awsconfig.WithRegion(region),
	)
	if err != nil {
		return aws.Config{}, "", fmt.Errorf("unable to load AWS SDK config: %v", err)
	}
	return cfg, region, nil
}

// loadGCSClient loads Google Cloud Storage client
func loadGCSClient() (*storage.Client, error) {
	client, err := storage.NewClient(context.Background())
	if err != nil {
		return nil, fmt.Errorf("unable to create GCS client: %v", err)
	}
	return client, nil
}

// parseBuckets parses bucket configuration from Viper
func parseBuckets() map[string]BucketConfig {
	bucketsMap := make(map[string]BucketConfig)
	bucketsRaw := viper.GetStringMap("buckets")

	for key, value := range bucketsRaw {
		if bucketMap, ok := value.(map[string]interface{}); ok {
			bucketsMap[key] = BucketConfig{
				BucketName: getString(bucketMap, "bucket_name", key),
				Platform:   getString(bucketMap, "platform", "s3"),
				Region:     getString(bucketMap, "region", ""),
			}
		}
	}

	return bucketsMap
}

// SetConfigValue sets a configuration value (used for CLI flags)
func SetConfigValue(key string, value interface{}) {
	viper.Set(key, value)
}

// getString safely extracts string value from map with default
func getString(m map[string]interface{}, key, defaultValue string) string {
	if value, exists := m[key]; exists {
		if str, ok := value.(string); ok {
			return str
		}
	}
	return defaultValue
}
