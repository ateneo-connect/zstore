package objectstore

import (
	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	log "github.com/sirupsen/logrus"
)

type S3Store struct {
	Client        *s3.Client
	TaggingClient *resourcegroupstaggingapi.Client
}

func NewS3ObjectStore(awsConfig aws.Config) *S3Store {
	client := s3.NewFromConfig(awsConfig)
	if client == nil {
		log.Fatal("Failed to create S3 client")
	}

	taggingClient := resourcegroupstaggingapi.NewFromConfig(awsConfig)
	if taggingClient == nil {
		log.Fatal("Failed to create Resource Groups Tagging API client")
	}

	return &S3Store{
		Client:        client,
		TaggingClient: taggingClient,
	}
}

// NewS3ObjectRepository creates a new S3 object repository, using the AWS
// SDK's own multipart upload defaults (5 MiB parts, concurrency 5) unless
// SetUploadTuning is called. SetUploadTuning exists for the version-2
// upload path (see UploadV2Params), where - one repository instance being
// shared by many concurrent shard pipes, times --parallel-segments - a
// smaller part size and concurrency keeps in-flight part buffers bounded.
// It is not called automatically here because repositories are shared,
// long-lived objects (registered once at startup and reused by every
// command and every concurrent caller); changing their tuning in place
// while other uploads might be using them would race.
func NewS3ObjectRepository(client *s3.Client, bucketName string) S3ObjectRepository {
	return S3ObjectRepository{
		client:     client,
		bucketName: bucketName,
	}
}

// NewGCSObjectRepository creates a new GCS object repository
func NewGCSObjectRepository(client *storage.Client, bucketName string) GCSObjectRepository {
	return GCSObjectRepository{
		client:     client,
		bucketName: bucketName,
	}
}
