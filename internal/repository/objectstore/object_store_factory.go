// Package objectstore provides object storage repository implementations and factory.
package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ObjectRepository defines the interface for object storage operations
type ObjectRepository interface {
	Upload(ctx context.Context, key string, r io.Reader) (string, error)
	Download(ctx context.Context, key string, dest io.WriterAt) error
	// OpenReader opens a ranged read of length bytes starting at offset in
	// the object at key. The caller must Close the returned reader. Used
	// by the download path to read individual shard blocks without
	// downloading a whole shard object first. total is the object's full
	// size, reported by the backend on this same request (S3's
	// Content-Range, GCS's Reader.Size) at no extra cost, so the download
	// path can detect a shard object of the wrong size without a separate
	// call; it is -1 if the backend did not report it.
	OpenReader(ctx context.Context, key string, offset, length int64) (r io.ReadCloser, total int64, err error)
	Delete(ctx context.Context, key string) error
	DeletePrefix(ctx context.Context, prefix string) error
	GetBucketName() string
	GetStorageType() string
}

// RequireTrailingSlash rejects a prefix that does not end in "/": callers
// build prefixes that end in "/", and a DeletePrefix implementation must
// not append anything to a caller-supplied prefix itself (appending "/"
// here would silently turn "data/a" into a sweep that also catches
// sibling keys like "data/ab/..."). Every DeletePrefix implementation
// calls this before listing anything.
func RequireTrailingSlash(prefix string) error {
	if !strings.HasSuffix(prefix, "/") {
		return fmt.Errorf("DeletePrefix: prefix %q must end in \"/\"", prefix)
	}
	return nil
}

// IsNotFound reports whether err is the specific failure of deleting (or
// otherwise addressing) an object that doesn't exist - treated as success,
// not failure, by delete paths that may be asked to remove a shard more
// than once (cleanup, retried deletes). S3's DeleteObject already treats a
// missing key as success with no error, so only the GCS wrapping needs
// checking here.
func IsNotFound(err error) bool {
	return errors.Is(err, storage.ErrObjectNotExist)
}

// RepositoryType represents the type of object storage
type RepositoryType string

const (
	S3Type  RepositoryType = "s3"
	GCSType RepositoryType = "gcs"
	// Add more types as needed
)

// BucketConfig holds configuration for a storage bucket
type BucketConfig struct {
	Name   string
	Type   RepositoryType
	Region string // Required for S3, optional for GCS
}

// ObjectRepositoryFactory creates object repository instances
type ObjectRepositoryFactory struct {
	awsConfig aws.Config
	gcsClient *storage.Client
	s3Clients map[string]*s3.Client // Cache S3 clients by region
}

// NewObjectRepositoryFactory creates a new factory
func NewObjectRepositoryFactory(awsConfig aws.Config, gcsClient *storage.Client) *ObjectRepositoryFactory {
	return &ObjectRepositoryFactory{
		awsConfig: awsConfig,
		gcsClient: gcsClient,
		s3Clients: make(map[string]*s3.Client),
	}
}

// CreateRepository creates a repository based on bucket configuration
func (f *ObjectRepositoryFactory) CreateRepository(config BucketConfig) (ObjectRepository, error) {
	switch config.Type {
	case S3Type:
		if config.Region == "" {
			return nil, fmt.Errorf("region is required for S3 bucket: %s", config.Name)
		}
		client, err := f.getS3Client(config.Region)
		if err != nil {
			return nil, err
		}
		repo := NewS3ObjectRepository(client, config.Name)
		return &repo, nil
	case GCSType:
		if f.gcsClient == nil {
			return nil, fmt.Errorf("GCS client not configured")
		}
		repo := NewGCSObjectRepository(f.gcsClient, config.Name)
		return &repo, nil
	default:
		return nil, fmt.Errorf("unsupported repository type: %s", config.Type)
	}
}

// getS3Client gets or creates an S3 client for the specified region. The
// client carries NewTimeoutTransport's dial/TLS/response-header timeouts
// on a copy of awsConfig, so the shared config used elsewhere (DynamoDB)
// is unaffected.
func (f *ObjectRepositoryFactory) getS3Client(region string) (*s3.Client, error) {
	if client, exists := f.s3Clients[region]; exists {
		return client, nil
	}

	// Create new S3 client for this region
	cfg := f.awsConfig.Copy()
	cfg.Region = region
	cfg.HTTPClient = NewTimeoutHTTPClient()
	client := s3.NewFromConfig(cfg)
	f.s3Clients[region] = client
	return client, nil
}

// ParseBucketConfig parses bucket configuration from string
// Formats: "s3://bucket-name", "gs://bucket-name", "s3:bucket-name", or "bucket-name" (defaults to S3)
func ParseBucketConfig(bucketStr string) (BucketConfig, error) {
	bucketStr = strings.TrimSpace(bucketStr)

	// Handle URI format (s3://, gs://)
	if strings.Contains(bucketStr, "://") {
		parts := strings.SplitN(bucketStr, "://", 2)
		if len(parts) != 2 {
			return BucketConfig{}, fmt.Errorf("invalid URI format: %s", bucketStr)
		}

		scheme := strings.ToLower(strings.TrimSpace(parts[0]))
		bucketName := strings.TrimSpace(parts[1])

		if bucketName == "" {
			return BucketConfig{}, fmt.Errorf("bucket name cannot be empty")
		}

		var repoType RepositoryType
		switch scheme {
		case "s3":
			repoType = S3Type
		case "gs":
			repoType = GCSType
		default:
			return BucketConfig{}, fmt.Errorf("unsupported scheme: %s", scheme)
		}

		return BucketConfig{
			Name: bucketName,
			Type: repoType,
		}, nil
	}

	// Handle colon format (s3:bucket-name)
	parts := strings.SplitN(bucketStr, ":", 2)
	if len(parts) != 2 {
		// Default to S3 for backward compatibility
		return BucketConfig{
			Name: bucketStr,
			Type: S3Type,
		}, nil
	}

	repoType := RepositoryType(strings.ToLower(strings.TrimSpace(parts[0])))
	bucketName := strings.TrimSpace(parts[1])

	if bucketName == "" {
		return BucketConfig{}, fmt.Errorf("bucket name cannot be empty")
	}

	return BucketConfig{
		Name: bucketName,
		Type: repoType,
	}, nil
}
