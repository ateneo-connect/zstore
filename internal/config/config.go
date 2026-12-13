package config

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"net/http"
	"os"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"google.golang.org/api/option"
	transporthttp "google.golang.org/api/transport/http"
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
	// PlacementStrategy selects the placement algorithm (see
	// internal/placement.Strategies) new uploads use.
	PlacementStrategy string `yaml:"placement_strategy"`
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

	return &Config{
		LogLevel:          viper.GetString("log_level"),
		AwsConfig:         awsConfig,
		DynamoDBRegion:    dynamoDBRegion,
		GcsClient:         gcsClient,
		DynamoDBTable:     viper.GetString("dynamodb_table"),
		Buckets:           buckets,
		PlacementStrategy: viper.GetString("placement_strategy"),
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

	// Bind each flag to the exact underscored key the config reads above,
	// rather than viper.BindPFlags, which would key it by the flag's own
	// hyphenated name - a key config.go never looks up, so the flag would
	// be silently ignored. A caller that doesn't register one of these
	// flags on rootCmd (as some tests don't) just doesn't get that
	// binding, the same way viper.BindPFlags would have skipped it.
	flags := rootCmd.PersistentFlags()
	flagBindings := map[string]string{
		"log_level":          "log-level",
		"dynamodb_table":     "dynamodb-table",
		"placement_strategy": "placement-strategy",
	}
	for configKey, flagName := range flagBindings {
		flag := flags.Lookup(flagName)
		if flag == nil {
			continue
		}
		if err := viper.BindPFlag(configKey, flag); err != nil {
			return fmt.Errorf("failed to bind flag %q: %w", flagName, err)
		}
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
	viper.SetDefault("placement_strategy", placement.RoundRobinStrategy)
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

// loadGCSClient loads Google Cloud Storage client, with
// objectstore.NewTimeoutTransport's dial/TLS/response-header timeouts
// (see the service package's C3 fix) so a server that stops responding
// fails the request instead of hanging it. transporthttp.NewTransport
// wraps that transport with the SDK's normal credential discovery
// (Application Default Credentials, etc.) - passing a plain *http.Client
// via option.WithHTTPClient instead would skip authentication entirely,
// since the SDK then assumes the given client already handles it.
func loadGCSClient() (*storage.Client, error) {
	ctx := context.Background()
	rt, err := transporthttp.NewTransport(ctx, objectstore.NewTimeoutTransport())
	if err != nil {
		return nil, fmt.Errorf("unable to configure GCS transport: %v", err)
	}
	client, err := storage.NewClient(ctx, option.WithHTTPClient(&http.Client{Transport: rt}))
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
