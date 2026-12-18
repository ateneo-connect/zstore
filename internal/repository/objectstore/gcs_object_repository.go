package objectstore

import (
	"context"
	"fmt"
	"io"

	"cloud.google.com/go/storage"
	log "github.com/sirupsen/logrus"
	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// GCSObjectRepository implements ObjectRepository for Google Cloud Storage
type GCSObjectRepository struct {
	client     *storage.Client
	bucketName string

	// newWriter, if non-nil, replaces the real SDK writer construction
	// in Upload. NewGCSObjectRepository never sets it: production
	// Upload always uses the real *storage.Writer from
	// bucket.Object(key).NewWriter. Tests set it directly (this type
	// is unexported, so only package-internal tests can) to drive
	// Upload's own classification against a fake writer - seeing the
	// error Upload actually returns - without a real GCS connection.
	newWriter func(ctx context.Context, key string) gcsWriter
}

// gcsWriter is the part of *storage.Writer that uploadViaWriter needs. The
// GCS SDK may report Write success for data it has not actually sent yet
// (anything within one ChunkSize of the end): the real result of the
// upload only arrives from Close.
type gcsWriter interface {
	io.Writer
	Close() error
}

// openWriter returns the writer Upload sends reader through: the real
// SDK writer, unless newWriter has been set to substitute a fake one.
func (r *GCSObjectRepository) openWriter(ctx context.Context, key string) gcsWriter {
	if r.newWriter != nil {
		return r.newWriter(ctx, key)
	}
	bucket := r.client.Bucket(r.bucketName)
	return bucket.Object(key).NewWriter(ctx)
}

// Upload uploads an object to GCS. guardedCtx carries the watchdog
// value uploadWatchdogTransport looks for on every authenticated HTTP
// request this call issues (see newUploadWatchdogContext); canceling
// it stops this call without touching the caller's own ctx.
func (r *GCSObjectRepository) Upload(ctx context.Context, key string, reader io.Reader, options UploadOptions) (string, error) {
	if err := options.Validate(); err != nil {
		return "", err
	}

	log.Debugf("Uploading to GCS: gs://%s/%s", r.bucketName, key)

	guardedCtx, cancel := newUploadWatchdogContext(ctx)
	defer cancel(nil)
	writer := r.openWriter(guardedCtx, key)

	if err := uploadViaWriter(writer, reader, func() { cancel(nil) }); err != nil {
		if isUploadBodyStall(guardedCtx) {
			return "", fmt.Errorf("%w: %w", zerrors.ErrUploadBodyStalled, err)
		}
		return "", classifyGCSError(err)
	}

	return fmt.Sprintf("%s/%s", r.bucketName, key), nil
}

// uploadViaWriter copies reader into writer and finalizes the upload,
// returning writer.Close's error - the SDK's real result for the write -
// instead of discarding it. On a copy error it cancels rather than closing,
// so no partial object is committed.
func uploadViaWriter(writer gcsWriter, reader io.Reader, cancel func()) error {
	if _, err := io.Copy(writer, reader); err != nil {
		cancel()
		return fmt.Errorf("failed to upload to GCS: %w", err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("finalize GCS upload: %w", err)
	}
	return nil
}

// Download downloads an object from GCS
func (r *GCSObjectRepository) Download(ctx context.Context, key string, dest io.WriterAt) error {
	log.Debugf("Downloading from GCS: gs://%s/%s", r.bucketName, key)

	bucket := r.client.Bucket(r.bucketName)
	obj := bucket.Object(key)

	reader, err := obj.NewReader(ctx)
	if err != nil {
		return classifyGCSError(fmt.Errorf("failed to create GCS reader: %w", err))
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		return classifyGCSError(fmt.Errorf("failed to read from GCS: %w", err))
	}

	// Write to destination at offset 0
	_, err = dest.WriteAt(data, 0)
	if err != nil {
		return fmt.Errorf("failed to write to destination: %w", err)
	}

	log.Debugf("Completed GCS download for %s, wrote %d bytes", key, len(data))
	return nil
}

// OpenReader opens a ranged read of length bytes starting at offset in the
// GCS object at key. The object's full size comes from the returned
// reader's Attrs.Size field, which GCS reports regardless of the
// requested range, so no separate attribute lookup is needed; the
// deprecated Reader.Size method is not used (see "Reader.Attrs.Size"
// deprecation notice on Reader.Size).
func (r *GCSObjectRepository) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	bucket := r.client.Bucket(r.bucketName)
	obj := bucket.Object(key)
	reader, err := obj.NewRangeReader(ctx, offset, length)
	if err != nil {
		return nil, -1, classifyGCSError(fmt.Errorf("failed to open GCS range reader: %w", err))
	}
	return reader, reader.Attrs.Size, nil
}

// Delete deletes an object from GCS
func (r *GCSObjectRepository) Delete(ctx context.Context, key string) error {
	bucket := r.client.Bucket(r.bucketName)
	obj := bucket.Object(key)

	err := obj.Delete(ctx)
	if err != nil {
		return classifyGCSError(fmt.Errorf("failed to delete from GCS: %w", err))
	}

	return nil
}

// DeletePrefix deletes all objects with the given prefix from GCS. prefix
// must end in "/"; see RequireTrailingSlash.
func (r *GCSObjectRepository) DeletePrefix(ctx context.Context, prefix string) error {
	if err := RequireTrailingSlash(prefix); err != nil {
		return err
	}

	bucket := r.client.Bucket(r.bucketName)

	// List objects with prefix
	query := &storage.Query{Prefix: prefix}
	it := bucket.Objects(ctx, query)

	for {
		attrs, err := it.Next()
		if err == storage.ErrObjectNotExist {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to list objects with prefix %s: %w", prefix, err)
		}

		// Delete each object
		obj := bucket.Object(attrs.Name)
		if err := obj.Delete(ctx); err != nil {
			log.Warnf("Failed to delete object %s: %v", attrs.Name, err)
		}
	}

	return nil
}

// GetBucketName returns the bucket name
func (r *GCSObjectRepository) GetBucketName() string {
	return r.bucketName
}

// GetStorageType returns the storage type
func (r *GCSObjectRepository) GetStorageType() string {
	return "gcs"
}
