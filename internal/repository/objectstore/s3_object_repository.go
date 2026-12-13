package objectstore

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// uploadPartSize and uploadConcurrency tune every S3 repository's
// multipart uploader. Fixed, not a flag: cmd used to set these once via
// SetUploadTuning right after construction, but nothing in this
// codebase ever configured a different value.
const (
	uploadPartSize    = 5 * 1024 * 1024
	uploadConcurrency = 3
)

// S3ObjectRepository manages S3 interactions for objects.
type S3ObjectRepository struct {
	client     *s3.Client
	bucketName string
}

// GetBucketName returns the bucket name.
func (r *S3ObjectRepository) GetBucketName() string {
	return r.bucketName
}

// GetStorageType returns the object store type.
func (r *S3ObjectRepository) GetStorageType() string {
	return "s3"
}

// Upload uploads an object file to S3
func (r *S3ObjectRepository) Upload(ctx context.Context, key string, reader io.Reader) (string, error) {
	uploader := manager.NewUploader(r.client, func(u *manager.Uploader) {
		u.PartSize = uploadPartSize
		u.Concurrency = uploadConcurrency
	})

	input := &s3.PutObjectInput{
		Bucket: aws.String(r.bucketName),
		Key:    aws.String(key),
		Body:   reader,
	}

	_, err := uploader.Upload(ctx, input)
	if err != nil {
		return "", err
	}
	return r.bucketName + "/" + key, nil
}

// Download downloads an object file from S3
// TODO: Handle large files that exceed available memory. Current implementation
// pre-allocates entire file size in memory which will fail for very large objects.
// Consider: size limit check, temp file fallback, or hybrid approach (small files in memory, large files to temp file)
func (r *S3ObjectRepository) Download(ctx context.Context, key string, dest io.WriterAt) error {
	downloader := manager.NewDownloader(r.client)
	_, err := downloader.Download(ctx, dest, &s3.GetObjectInput{
		Bucket: aws.String(r.bucketName),
		Key:    aws.String(key),
	})
	return err
}

// OpenReader opens a ranged read of length bytes starting at offset in the
// S3 object at key, using GetObject's Range header. The object's full size
// comes from the Content-Range header S3 returns on every ranged GET
// ("bytes start-end/total"), so no separate HeadObject call is needed.
func (r *S3ObjectRepository) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	rangeHeader := fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	out, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(r.bucketName),
		Key:    aws.String(key),
		Range:  aws.String(rangeHeader),
	})
	if err != nil {
		return nil, -1, err
	}
	return out.Body, contentRangeTotal(out.ContentRange), nil
}

// contentRangeTotal parses the total object size out of a Content-Range
// header of the form "bytes start-end/total", returning -1 if header is nil
// or not in that form.
func contentRangeTotal(header *string) int64 {
	if header == nil {
		return -1
	}
	_, totalStr, ok := strings.Cut(*header, "/")
	if !ok {
		return -1
	}
	total, err := strconv.ParseInt(totalStr, 10, 64)
	if err != nil {
		return -1
	}
	return total
}

// Delete removes an object file from S3
func (r *S3ObjectRepository) Delete(ctx context.Context, key string) error {
	_, err := r.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(r.bucketName),
		Key:    aws.String(key),
	})
	return err
}

// DeletePrefix removes all objects with the given prefix from S3. prefix
// must end in "/"; see RequireTrailingSlash.
func (r *S3ObjectRepository) DeletePrefix(ctx context.Context, prefix string) error {
	if err := RequireTrailingSlash(prefix); err != nil {
		return err
	}

	// List objects with the prefix
	listInput := &s3.ListObjectsV2Input{
		Bucket: aws.String(r.bucketName),
		Prefix: aws.String(prefix),
	}

	for {
		result, err := r.client.ListObjectsV2(ctx, listInput)
		if err != nil {
			return err
		}

		// Delete objects using existing Delete function
		for _, obj := range result.Contents {
			if err := r.Delete(ctx, *obj.Key); err != nil {
				return err
			}
		}

		// Check if there are more objects to delete
		if result.IsTruncated == nil || !*result.IsTruncated {
			break
		}
		listInput.ContinuationToken = result.NextContinuationToken
	}

	return nil
}
