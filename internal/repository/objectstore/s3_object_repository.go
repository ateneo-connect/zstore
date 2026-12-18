package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	log "github.com/sirupsen/logrus"
	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// multipartAbortTimeout bounds the detached cleanup context used to
// abort a failed multipart upload: this budget is independent of the
// transfer's own cancellation and retry budgets. A var, not a const,
// so tests can shorten it instead of waiting out the real 60 seconds.
var multipartAbortTimeout = 60 * time.Second

// uploadPartSize, uploadConcurrency, uploadMultipartThreshold and
// uploadMaxParts tune every S3 repository's transfer-manager uploader.
// Fixed, not a flag: cmd used to set these once via SetUploadTuning
// right after construction, but nothing in this codebase ever
// configured a different value. uploadMultipartThreshold matches
// uploadPartSize exactly, so a seekable body of exactly that many
// bytes takes the multipart path rather than a single PutObject - see
// the "Upload threshold boundary" scenario.
const (
	uploadPartSize           = 5 * 1024 * 1024
	uploadConcurrency        = 3
	uploadMultipartThreshold = 5 * 1024 * 1024
	uploadMaxParts           = 10000
)

// downloadPartSize, downloadConcurrency and downloadBodyMaxRetries tune
// every S3 repository's raw WriterAt download: ranges mode, 5 MiB
// ranges, up to five concurrent range requests, and four total attempts
// per failing response body (the initial attempt plus three retries),
// matching this repository's previous download budget.
const (
	downloadPartSize       = 5 * 1024 * 1024
	downloadConcurrency    = 5
	downloadBodyMaxRetries = 4
)

// S3ObjectRepository manages S3 interactions for objects.
type S3ObjectRepository struct {
	client     *s3.Client
	bucketName string

	// runTransfer, if non-nil, replaces doTransfer as the one place
	// Upload actually performs the transfer. NewS3ObjectRepository never
	// sets it: production Upload always calls doTransfer, which builds
	// the real transfermanager.Client with the fixed tuning constants
	// below. Tests in this package (unexported, so only they can) set
	// it to capture the exact UploadObjectInput a call would use -
	// including for metadata representing far more bytes than this
	// process could hold - without ever constructing a real SDK buffer
	// or issuing a request, or to compose the real transfermanager
	// constructor with test-only scaled part size/threshold/max parts
	// against a fake S3APIClient. No exported test-only knob or
	// package-global mutation is involved.
	runTransfer func(ctx context.Context, client transfermanager.S3APIClient, input *transfermanager.UploadObjectInput) (*transfermanager.UploadObjectOutput, error)
}

// transfer performs the UploadObject call input describes against
// client: doTransfer, unless runTransfer has been set to substitute a
// capturing or scaled one.
func (r *S3ObjectRepository) transfer(ctx context.Context, client transfermanager.S3APIClient, input *transfermanager.UploadObjectInput) (*transfermanager.UploadObjectOutput, error) {
	if r.runTransfer != nil {
		return r.runTransfer(ctx, client, input)
	}
	return r.doTransfer(ctx, client, input)
}

// productionTransferOptions applies this repository's production
// transfermanager tuning to o: the fixed 5 MiB base part size, 5 MiB
// multipart threshold, concurrency 3, 10,000-part maximum, the fixed
// abort-cleanup FailTimeout, and the live client's checksum policy.
// doTransfer is the only production caller. Tests call this method
// directly (see TestS3SizedUploadPartSizingBoundary's "captured
// production options" subtest) to assert on the exact values
// production uses, rather than a parallel copy of the same constants
// that could silently drift from what doTransfer actually configures.
func (r *S3ObjectRepository) productionTransferOptions(o *transfermanager.Options) {
	o.PartSizeBytes = uploadPartSize
	o.Concurrency = uploadConcurrency
	o.MultipartUploadThreshold = uploadMultipartThreshold
	o.MaxUploadParts = uploadMaxParts
	o.FailTimeout = multipartAbortTimeout
	o.RequestChecksumCalculation = r.client.Options().RequestChecksumCalculation
}

// doTransfer builds the production transfermanager.Client (see
// productionTransferOptions) and calls its UploadObject. This is the
// only place that constructs the production client, so every
// production call (and every test that does not override runTransfer)
// goes through exactly this construction.
func (r *S3ObjectRepository) doTransfer(ctx context.Context, client transfermanager.S3APIClient, input *transfermanager.UploadObjectInput) (*transfermanager.UploadObjectOutput, error) {
	tm := transfermanager.New(client, r.productionTransferOptions)
	return tm.UploadObject(ctx, input)
}

// GetBucketName returns the bucket name.
func (r *S3ObjectRepository) GetBucketName() string {
	return r.bucketName
}

// GetStorageType returns the object store type.
func (r *S3ObjectRepository) GetStorageType() string {
	return "s3"
}

// Upload uploads an object to S3 using transfermanager's UploadObject,
// built on a per-call abort adapter (see s3AbortAdapter) so a failed
// multipart upload's cleanup keeps its own independent deadline and
// cause reporting instead of racing transfer cancellation. The returned
// error is classified at this boundary (see classifyS3Error): a
// non-retryable API code, HTTP status, or part-limit failure is marked
// ErrPermanent, and a cleanup failure is marked ErrCleanupFailed,
// without affecting the transfer classification.
//
// Every part is buffered, including for a seekable reader: transfermanager
// does not reuse the old manager's unbuffered io.NewSectionReader path for
// ReaderAt+Seeker bodies, so a quiet whole-file *os.File upload now costs
// roughly (uploadConcurrency+1)*uploadPartSize of pooled memory per shard,
// not zero - more for a known size large enough to raise the part size
// (see below). A seekable body of exactly uploadMultipartThreshold bytes
// takes the multipart path (one create/complete pair plus one part), the
// same as any larger body - only a body strictly under the threshold uses
// a single PutObject.
//
// options.Size, if present, is forwarded as ContentLength: transfermanager
// then raises the part size above uploadPartSize as needed to keep the
// transfer within uploadMaxParts parts (floor(size/uploadMaxParts)+1 once
// the base part size would need more), removing the former ~48.8 GiB
// ceiling for any upload that can report its size (zstore issue #24). A
// seekable reader can still be sized by transfermanager itself even with
// options.Size absent. An unknown-length, non-seekable reader keeps
// uploadPartSize and still fails once it would need more than
// uploadMaxParts parts, i.e. above uploadMaxParts*uploadPartSize bytes
// (~48.8 GiB at these settings).
func (r *S3ObjectRepository) Upload(ctx context.Context, key string, reader io.Reader, options UploadOptions) (string, error) {
	if err := options.Validate(); err != nil {
		return "", err
	}

	guardedCtx, cancel := newUploadWatchdogContext(ctx)
	defer cancel(nil)

	adapter := &s3AbortAdapter{Client: r.client, originalCtx: ctx, bucket: r.bucketName, key: key}

	input := &transfermanager.UploadObjectInput{
		Bucket:        aws.String(r.bucketName),
		Key:           aws.String(key),
		Body:          reader,
		ContentLength: options.Size,
	}

	_, err := r.transfer(guardedCtx, adapter, input)
	if err != nil {
		if isUploadBodyStall(guardedCtx) {
			err = fmt.Errorf("%w: %w", zerrors.ErrUploadBodyStalled, err)
		}
		return "", classifyS3Error(err)
	}
	return r.bucketName + "/" + key, nil
}

// s3AbortAdapter forwards every S3APIClient call transfermanager's
// uploader issues to the real client unchanged, except
// AbortMultipartUpload: on a failed or canceled multipart transfer,
// transfermanager calls AbortMultipartUpload itself once, after every
// part worker has returned (see decision 3 in the change's design).
// This adapter is the one place that cleanup is adapted to this
// repository's independent-deadline, NoSuchUpload-normalizing contract:
//   - originalCtx, captured before the transfer's own guardedCtx wraps
//     it, is the context cleanup actually uses - detached from the
//     transfer's cancellation via context.WithoutCancel and bounded by
//     its own multipartAbortTimeout deadline, so neither caller
//     cancellation nor a sibling shard's failure can prevent the abort,
//     and a stalled backend cannot hold cleanup open indefinitely.
//   - A successful abort, or NoSuchUpload, is reported as success: no
//     cleanup-failure marker is manufactured for either case.
//   - Any other abort failure is logged (naming the bucket, key, and
//     upload ID) and returned wrapped in CleanupError, so
//     transfermanager's own errors.Join(abortErr, transferErr) - which
//     it performs unconditionally - carries a marker retry
//     classification can find and skip, without ever affecting the
//     transfer error it is joined with.
//
// There is exactly one abort operation per failed multipart transfer:
// this adapter never calls AbortMultipartUpload itself, and nothing
// else in this repository calls it a second time after
// transfermanager's own call returns.
type s3AbortAdapter struct {
	*s3.Client
	originalCtx context.Context
	bucket, key string
}

func (a *s3AbortAdapter) AbortMultipartUpload(_ context.Context, in *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(a.originalCtx), multipartAbortTimeout)
	defer cancel()

	out, err := a.Client.AbortMultipartUpload(abortCtx, in, optFns...)
	if err == nil {
		return out, nil
	}
	var noSuchUpload *types.NoSuchUpload
	if errors.As(err, &noSuchUpload) {
		return out, nil
	}
	uploadID := aws.ToString(in.UploadId)
	log.Warnf("failed to abort multipart upload %s for %s/%s: %v", uploadID, a.bucket, a.key, err)
	return out, MarkCleanupFailed(fmt.Errorf("abort multipart upload %s for %s/%s: %w", uploadID, a.bucket, a.key, err))
}

// Download downloads an object from S3 using transfermanager's
// DownloadObject in ranges mode: 5 MiB ranges, concurrency 5, and four
// total attempts per failing response body, matching this repository's
// previous raw-download budget. This replaces the old manager's
// WriterAt downloader, which (contrary to a since-removed comment on
// this method) never buffered the whole object in memory either; the
// actual bound here is transfermanager's own fixed-size async write
// pool - min(downloadPartSize, 8 MiB) per buffer, 32 write workers, and
// a 64-job queue - independent of object size. dest is never closed
// here: that pool only ever writes to it, through those bounded
// workers, and every write queued before a failure or cancellation is
// joined before this returns, so no write reaches dest after this
// method does.
//
// transfermanager's errReadingBody wraps a body-read failure without an
// Unwrap, which can hide the caller's own cancellation cause: if ctx was
// canceled and that cause is not already part of the returned error,
// it is joined in so the caller's cancellation remains
// errors.Is-matchable.
func (r *S3ObjectRepository) Download(ctx context.Context, key string, dest io.WriterAt) error {
	tm := transfermanager.New(r.client, func(o *transfermanager.Options) {
		o.GetObjectType = tmtypes.GetObjectRanges
		o.PartSizeBytes = downloadPartSize
		o.Concurrency = downloadConcurrency
		o.PartBodyMaxRetries = downloadBodyMaxRetries
	})

	_, err := tm.DownloadObject(ctx, &transfermanager.DownloadObjectInput{
		Bucket:   aws.String(r.bucketName),
		Key:      aws.String(key),
		WriterAt: dest,
	})
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		err = errors.Join(err, ctxErr)
	}
	return classifyS3Error(err)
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
		return nil, -1, classifyS3Error(err)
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
	return classifyS3Error(err)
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
			return classifyS3Error(err)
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
