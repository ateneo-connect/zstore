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
	"github.com/schollz/progressbar/v3"
)

// DefaultUploadPartSize is the smallest part size S3 multipart upload
// accepts (except for the final part), used as the default for version-2
// segment uploads so that in-flight part buffers stay bounded: with
// DefaultUploadConcurrency and one uploader per shard pipe, memory for
// uploads scales as (data_shards+parity_shards) x parallel_segments x
// DefaultUploadPartSize x DefaultUploadConcurrency.
const DefaultUploadPartSize = manager.DefaultUploadPartSize

// DefaultUploadConcurrency is the default number of concurrent parts each
// uploader sends, kept at 1 since concurrency across segments and shards
// already comes from running multiple uploaders in parallel.
const DefaultUploadConcurrency = 1

// S3ObjectRepository manages S3 interactions for objects.
type S3ObjectRepository struct {
	client            *s3.Client
	bucketName        string
	partSize          int64
	uploadConcurrency int
}

// GetBucketName returns the bucket name.
func (r *S3ObjectRepository) GetBucketName() string {
	return r.bucketName
}

// GetStorageType returns the object store type.
func (r *S3ObjectRepository) GetStorageType() string {
	return "s3"
}

// SetUploadTuning configures the multipart upload part size and
// concurrency used by Upload. partSize below the S3 minimum (5 MiB) or
// concurrency below 1 are ignored, keeping the existing value.
func (r *S3ObjectRepository) SetUploadTuning(partSize int64, concurrency int) {
	if partSize >= manager.MinUploadPartSize {
		r.partSize = partSize
	}
	if concurrency >= 1 {
		r.uploadConcurrency = concurrency
	}
}

// Upload uploads an object file to S3
func (r *S3ObjectRepository) Upload(ctx context.Context, key string, reader io.Reader, quiet bool) (string, error) {
	uploader := manager.NewUploader(r.client, func(u *manager.Uploader) {
		if r.partSize > 0 {
			u.PartSize = r.partSize
		}
		if r.uploadConcurrency > 0 {
			u.Concurrency = r.uploadConcurrency
		}
	})

	seeker, ok := reader.(io.Seeker)
	var size int64 = -1
	if ok {
		if current, err := seeker.Seek(0, io.SeekCurrent); err == nil {
			if end, err := seeker.Seek(0, io.SeekEnd); err == nil {
				size = end - current
				seeker.Seek(current, io.SeekStart)
			}
		}
	}

	var proxyReader io.Reader = reader
	if !quiet {
		bar := progressbar.DefaultBytes(size, "uploading")
		pbReader := progressbar.NewReader(reader, bar)
		proxyReader = &pbReader
	}

	input := &s3.PutObjectInput{
		Bucket: aws.String(r.bucketName),
		Key:    aws.String(key),
		Body:   proxyReader,
	}

	_, err := uploader.Upload(ctx, input)
	if err != nil {
		return "", err
	}
	return r.bucketName + "/" + key, nil
}

// progressWriterAt wraps a WriterAt with a progress bar
type progressWriterAt struct {
	w   io.WriterAt
	bar *progressbar.ProgressBar
}

func (pw *progressWriterAt) WriteAt(p []byte, off int64) (n int, err error) {
	n, err = pw.w.WriteAt(p, off)
	if pw.bar != nil {
		pw.bar.Add(n)
	}
	return n, err
}

// Download downloads an object file from S3
// TODO: Handle large files that exceed available memory. Current implementation
// pre-allocates entire file size in memory which will fail for very large objects.
// Consider: size limit check, temp file fallback, or hybrid approach (small files in memory, large files to temp file)
func (r *S3ObjectRepository) Download(ctx context.Context, key string, dest io.WriterAt, quiet bool) error {
	downloader := manager.NewDownloader(r.client)

	// Add progress bar if not quiet
	var writer io.WriterAt = dest
	if !quiet {
		headResult, err := r.client.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: aws.String(r.bucketName),
			Key:    aws.String(key),
		})
		if err == nil && headResult.ContentLength != nil {
			bar := progressbar.DefaultBytes(*headResult.ContentLength, "downloading")
			writer = &progressWriterAt{w: dest, bar: bar}
		}
	}

	_, err := downloader.Download(ctx, writer, &s3.GetObjectInput{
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

// DeletePrefix removes all objects with the given prefix from S3
func (r *S3ObjectRepository) DeletePrefix(ctx context.Context, prefix string) error {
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
