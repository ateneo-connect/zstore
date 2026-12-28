package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"

	"cloud.google.com/go/storage"
	log "github.com/sirupsen/logrus"
	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// gcsDownloadBufferSize is the one reusable buffer Download reads
// through: fixed by owner decision, not an object-size cap or a
// configurable memory budget (see design Part 2.1).
const gcsDownloadBufferSize = 32 * 1024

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

// Download downloads an object from GCS. It opens one sequential
// NewReader stream and writes each piece read through a single
// reusable 32 KiB buffer to dest at increasing offsets, never
// accumulating the object in memory. The caller owns dest: Download
// never closes, syncs or truncates it, and performs no writes after
// returning.
func (r *GCSObjectRepository) Download(ctx context.Context, key string, dest io.WriterAt) error {
	log.Debugf("Downloading from GCS: gs://%s/%s", r.bucketName, key)

	// Reject an already canceled context before issuing any request:
	// no reader is opened and dest is never touched.
	if err := ctx.Err(); err != nil {
		return err
	}

	// transferCtx lets a local failure (destination error, missing
	// generation pin) stop any further SDK work; canceling it must
	// never be mistaken for the caller's own cancellation, so every
	// return path below reports ctx.Err() (the caller's context, not
	// this derived one) via joinCtxCause.
	transferCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	obj := r.client.Bucket(r.bucketName).Object(key)
	reader, err := obj.NewReader(transferCtx)
	if err != nil {
		return joinCtxCause(ctx, classifyGCSError(fmt.Errorf("failed to create GCS reader: %w", err)))
	}

	// The SDK only pins a generation once the first response actually
	// carries X-Goog-Generation (see readerReopen); without that pin,
	// a later SDK reopen after a body failure would read whatever the
	// latest generation then is, instead of recovering the same
	// object version this reader opened. Reject before consuming the
	// body or writing anything.
	if reader.Attrs.Generation <= 0 {
		return r.abortDownload(ctx, cancel, reader,
			fmt.Errorf("GCS reader for gs://%s/%s has no usable generation pin", r.bucketName, key))
	}

	buf := make([]byte, gcsDownloadBufferSize)
	var offset int64
	for {
		if err := ctx.Err(); err != nil {
			return r.abortDownload(ctx, cancel, reader, err)
		}

		n, readErr := reader.Read(buf)
		if n > 0 {
			if err := ctx.Err(); err != nil {
				return r.abortDownload(ctx, cancel, reader, err)
			}
			if offset > math.MaxInt64-int64(n) {
				return r.abortDownload(ctx, cancel, reader,
					fmt.Errorf("GCS download offset overflow for gs://%s/%s", r.bucketName, key))
			}

			wn, writeErr := dest.WriteAt(buf[:n], offset)
			if writeErr == nil && wn < n {
				writeErr = io.ErrShortWrite
			}
			if writeErr != nil {
				if readErr != nil && readErr != io.EOF {
					writeErr = errors.Join(writeErr, classifyGCSError(fmt.Errorf("failed to read from GCS: %w", readErr)))
				}
				return r.abortDownload(ctx, cancel, reader, writeErr)
			}
			offset += int64(wn)
		}

		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return r.abortDownload(ctx, cancel, reader, classifyGCSError(fmt.Errorf("failed to read from GCS: %w", readErr)))
		}
	}

	closeErr := r.closeDownloadReader(reader)
	cancel()
	if closeErr != nil {
		return joinCtxCause(ctx, closeErr)
	}

	log.Debugf("Completed GCS download for %s, wrote %d bytes", key, offset)
	return nil
}

// abortDownload cancels the transfer, closes reader and returns cause
// joined with any close failure and the caller's own cancellation
// cause (see joinCtxCause) - the single failure exit every Download
// return path uses once a reader has been opened.
func (r *GCSObjectRepository) abortDownload(ctx context.Context, cancel context.CancelFunc, reader *storage.Reader, cause error) error {
	cancel()
	closeErr := r.closeDownloadReader(reader)
	return joinCtxCause(ctx, errors.Join(cause, closeErr))
}

// closeDownloadReader closes reader, classifying a non-nil result the
// same way every other GCS SDK failure is classified.
func (r *GCSObjectRepository) closeDownloadReader(reader *storage.Reader) error {
	if err := reader.Close(); err != nil {
		return classifyGCSError(fmt.Errorf("close GCS reader: %w", err))
	}
	return nil
}

// joinCtxCause returns err joined with ctx's own cancellation cause
// when err does not already carry it, so a caller can always recognize
// its own cancellation via errors.Is regardless of which path produced
// err. nil stays nil.
func joinCtxCause(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return errors.Join(err, ctxErr)
	}
	return err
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
