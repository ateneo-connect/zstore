package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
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

// downloadCopyBufferSize and downloadBodyMaxAttempts tune every S3
// repository's raw streamed download: one reusable 32 KiB copy buffer
// per stream, and four total attempts per failing response body (the
// initial attempt plus three resumes) before giving up on that
// stream, matching this repository's previous download budget.
//
// rawDownloadStreams is the fixed number of concurrent ranged
// GetObject streams Download splits a raw object across, matching the
// default 4+2 shard GET's data-shard count (k=4) so the raw and
// erasure-coded GET comparison isolates coding overhead rather than
// stream count or piece size. Revised 2026-12-19: one long GET stream
// averaged about 37 MB/s at 10 GiB - S3's own per-stream throughput,
// confirmed against the AWS CLI, not zstore or the disk - well under
// four streams' aggregate.
const (
	downloadCopyBufferSize  = 32 * 1024
	downloadBodyMaxAttempts = 4
	rawDownloadStreams      = 4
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

// Download downloads an object from S3 with one HeadObject for its
// length and ETag, then reads it as up to rawDownloadStreams
// concurrent, contiguous, non-overlapping byte ranges (fewer, one
// byte each, if the object is smaller), each through its own direct
// ranged GetObject stream pinned to that ETag via If-Match (see
// downloadRange for the per-stream resume, validation and copy
// logic). A missing object fails permanently; a HeadObject with no
// ETag fails before any GetObject, since every stream's request, even
// its first, depends on pinning one. An empty object needs no
// GetObject at all.
//
// The streams share a context derived from ctx: the first stream to
// fail cancels it, stopping every other stream without a further
// request from any of them. Download waits for every stream to exit
// - so no destination write can occur after it returns - then returns
// that first failure. If ctx's own cancellation cause is not already
// part of it, it is joined in so it remains errors.Is-matchable, as
// before.
func (r *S3ObjectRepository) Download(ctx context.Context, key string, dest io.WriterAt) error {
	head, err := r.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(r.bucketName),
		Key:    aws.String(key),
	})
	if err != nil {
		return classifyS3Error(joinCancellationCause(ctx, err))
	}

	total := aws.ToInt64(head.ContentLength)
	if total == 0 {
		return nil
	}

	etag := aws.ToString(head.ETag)
	if etag == "" {
		return fmt.Errorf("object repository: cannot download %s/%s: HeadObject returned no ETag", r.bucketName, key)
	}

	streams := rawDownloadStreams
	if int64(streams) > total {
		streams = int(total)
	}

	groupCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		firstErr error
	)
	var wg sync.WaitGroup
	for i := 0; i < streams; i++ {
		start := int64(i) * total / int64(streams)
		end := int64(i+1)*total/int64(streams) - 1
		wg.Add(1)
		go func(start, end int64) {
			defer wg.Done()
			if err := r.downloadRange(groupCtx, key, etag, dest, start, end, total); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				mu.Unlock()
			}
		}(start, end)
	}
	wg.Wait()

	if firstErr == nil {
		return nil
	}
	return joinCancellationCause(ctx, firstErr)
}

// downloadRange reads the inclusive byte range [start, end] of the S3
// object at key into dest at matching offsets, resuming from its own
// next unwritten offset to end on a failed or short body, pinned to
// etag via If-Match on every request, including its first (see
// design.md decisions 2-4). ctx is the group context shared by every
// stream of one Download call: canceling it - by the caller, or
// because a sibling stream failed - stops this stream without a
// further request, and that stop is reported to the caller, which
// decides whether to join its own cancellation cause.
func (r *S3ObjectRepository) downloadRange(ctx context.Context, key, etag string, dest io.WriterAt, start, end, total int64) error {
	writer := io.NewOffsetWriter(dest, start)
	buf := make([]byte, downloadCopyBufferSize)

	offset := start
	noProgress := 0

	for {
		out, err := r.client.GetObject(ctx, &s3.GetObjectInput{
			Bucket:  aws.String(r.bucketName),
			Key:     aws.String(key),
			Range:   aws.String(fmt.Sprintf("bytes=%d-%d", offset, end)),
			IfMatch: aws.String(etag),
		})
		if err != nil {
			return classifyS3Error(err)
		}

		if err := validateRangedResponse(out, offset, end, total); err != nil {
			out.Body.Close()
			return err
		}

		written, status, copyErr := copyRemainingBody(writer, out.Body, end-offset+1, buf)
		out.Body.Close()
		offset += written

		switch status {
		case copyDone:
			return nil
		case copyOverlong:
			return MarkPermanent(fmt.Errorf("object repository: S3 range %d-%d of %s/%s delivered more bytes than requested", start, end, r.bucketName, key))
		case copyDestFailed:
			return copyErr
		default: // copyShortOrFailed
			if ctx.Err() != nil {
				return copyErr
			}
			if written > 0 {
				noProgress = 0
			} else {
				noProgress++
				if noProgress >= downloadBodyMaxAttempts {
					return fmt.Errorf("object repository: exhausted %d attempts without progress downloading range %d-%d of %s/%s: %w", downloadBodyMaxAttempts, start, end, r.bucketName, key, copyErr)
				}
			}
		}
	}
}

// joinCancellationCause joins ctx's own error into err, if ctx has
// been canceled and that cause is not already part of err, so the
// caller's cancellation remains errors.Is-matchable even behind an SDK
// wrapper that hides it.
func joinCancellationCause(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
		return errors.Join(err, ctxErr)
	}
	return err
}

// copyBodyStatus classifies the outcome of one copyRemainingBody call.
type copyBodyStatus int

const (
	// copyDone means remaining reached zero and the body had nothing
	// left to deliver.
	copyDone copyBodyStatus = iota
	// copyShortOrFailed means the body ended or errored before
	// remaining reached zero.
	copyShortOrFailed
	// copyOverlong means the body still had data after remaining
	// bytes had already been written.
	copyOverlong
	// copyDestFailed means writer returned an error; no further body
	// bytes were read.
	copyDestFailed
)

// copyRemainingBody copies at most remaining bytes from body into
// writer through buf, stopping as soon as writer fails (copyDestFailed)
// or body ends or errors before remaining is exhausted
// (copyShortOrFailed). Once remaining bytes have been written, it
// reads one more byte to detect a body that still has data
// (copyOverlong) without ever writing bytes past remaining.
func copyRemainingBody(writer io.Writer, body io.Reader, remaining int64, buf []byte) (written int64, status copyBodyStatus, err error) {
	for remaining > 0 {
		chunk := buf
		if int64(len(chunk)) > remaining {
			chunk = chunk[:remaining]
		}
		n, readErr := body.Read(chunk)
		if n > 0 {
			if _, writeErr := writer.Write(chunk[:n]); writeErr != nil {
				return written, copyDestFailed, writeErr
			}
			written += int64(n)
			remaining -= int64(n)
		}
		if readErr != nil {
			if remaining > 0 {
				return written, copyShortOrFailed, readErr
			}
			break
		}
	}

	var probe [1]byte
	if n, _ := body.Read(probe[:]); n > 0 {
		return written, copyOverlong, errors.New("object repository: S3 response body delivered more bytes than its reported length")
	}
	return written, copyDone, nil
}

// validateRangedResponse reports an error unless out is a 206 Partial
// Content response whose Content-Range exactly matches the requested
// inclusive range [start, end] and total - the only shape any ranged
// GetObject in a raw download, initial or resumed, should take.
func validateRangedResponse(out *s3.GetObjectOutput, start, end, total int64) error {
	status, _ := s3ResponseStatus(out.ResultMetadata)
	if status != http.StatusPartialContent {
		return fmt.Errorf("object repository: ranged S3 download returned status %d, want %d", status, http.StatusPartialContent)
	}
	gotStart, gotEnd, gotTotal, ok := parseContentRangeFull(aws.ToString(out.ContentRange))
	if !ok || gotStart != start || gotEnd != end || gotTotal != total {
		return fmt.Errorf("object repository: ranged S3 download Content-Range %q does not match bytes %d-%d/%d", aws.ToString(out.ContentRange), start, end, total)
	}
	return nil
}

// s3ResponseStatus extracts the HTTP status code of a successful S3
// response from its ResultMetadata.
func s3ResponseStatus(metadata smithymiddleware.Metadata) (int, bool) {
	resp, ok := awsmiddleware.GetRawResponse(metadata).(*smithyhttp.Response)
	if !ok || resp == nil {
		return 0, false
	}
	return resp.StatusCode, true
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
// or not in that form. Unlike parseContentRange, below, this never requires
// start to parse: OpenReader only ever needs the total, and S3 may answer a
// ranged request against a zero-byte object with "bytes */0" - a start that
// is deliberately not a number.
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

// parseContentRangeFull parses a Content-Range header of the form
// "bytes start-end/total" into all three components, for
// validateRangedResponse, which needs to compare each of them against
// the download's own expectations - unlike contentRangeTotal, above,
// an unparseable start or end makes the whole header invalid here.
func parseContentRangeFull(header string) (start, end, total int64, ok bool) {
	rangePart, totalStr, ok := strings.Cut(header, "/")
	if !ok {
		return 0, 0, 0, false
	}
	startStr, endStr, ok := strings.Cut(strings.TrimPrefix(rangePart, "bytes "), "-")
	if !ok {
		return 0, 0, 0, false
	}
	start, err1 := strconv.ParseInt(startStr, 10, 64)
	end, err2 := strconv.ParseInt(endStr, 10, 64)
	total, err3 := strconv.ParseInt(totalStr, 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0, false
	}
	return start, end, total, true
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
