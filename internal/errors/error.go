package errors

import "errors"

var (
	ErrEmptyFile                = errors.New("cannot upload empty file")
	ErrNotRegularFile           = errors.New("input must be a regular file")
	ErrBlockChecksum            = errors.New("shard object: block checksum mismatch")
	ErrBadShardHeader           = errors.New("shard object: bad header")
	ErrStripeUnrecoverable      = errors.New("stripe unrecoverable: too few blocks available for reconstruction")
	ErrObjectHashMismatch       = errors.New("reconstructed object sha-256 does not match stored hash")
	ErrUnknownPlacementStrategy = errors.New("unknown placement strategy")
	ErrMetadataNotFound         = errors.New("metadata not found")
	ErrUnsupportedFormatVersion = errors.New("unsupported object format version")
	ErrNoBucketsConfigured      = errors.New("no buckets configured")
	ErrBucketUnavailable        = errors.New("configured bucket unavailable")
	ErrInvalidObjectKey         = errors.New("invalid object key")
	ErrUploadBodyStalled        = errors.New("upload request body stalled: no transport progress for 60s")
	ErrAWSRegionNotConfigured   = errors.New(`DynamoDB region not configured. Please set region using one of:
1. config.yaml: dynamodb_region: us-east-1
2. Environment: export AWS_REGION=us-east-1
3. Environment: export AWS_DEFAULT_REGION=us-east-1

Common regions: us-east-1, us-west-2, eu-west-1, ap-southeast-1`)
	// ErrMultipartAbortFailed marks a cleanup-abort failure joined into
	// an upload error: it lets retry classification (see
	// internal/service/retry_classify.go) find and skip that branch, so
	// whether the abort itself succeeded never changes whether the
	// transfer error is retried.
	ErrMultipartAbortFailed = errors.New("multipart upload abort failed")
)
