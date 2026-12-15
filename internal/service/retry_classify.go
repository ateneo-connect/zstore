package service

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"google.golang.org/api/googleapi"
)

// nonRetryableAWSCodes names S3 error codes that can never succeed by
// retrying the same request unchanged: a permission problem, a bucket
// that doesn't exist, or a malformed request. Not exhaustive - anything
// not listed here falls through to the generic HTTP-status check below.
var nonRetryableAWSCodes = map[string]bool{
	"AccessDenied":          true,
	"AllAccessDisabled":     true,
	"InvalidAccessKeyId":    true,
	"SignatureDoesNotMatch": true,
	"NoSuchBucket":          true,
	"NoSuchKey":             true,
	"InvalidBucketName":     true,
	"InvalidRequest":        true,
	"InvalidArgument":       true,
	"MalformedXML":          true,
	"EntityTooLarge":        true,
}

// isRetryableUploadError reports whether a failed upload attempt's error
// might succeed on a later attempt. ctx is the caller's own context, not
// any derived context the attempt itself may have cancelled on failure:
// classification must tell "the caller gave up" apart from "a transport
// timeout fired", which the error value alone cannot do, since the Go
// standard library's dial and response-header timeouts both wrap
// context.DeadlineExceeded the same way the caller's own deadline would.
// Network errors, those transport timeouts, stalls (see stallGuardReader,
// which reports a plain error, not one of the types checked here),
// throttling and server (5xx) errors are retryable. The caller's own
// cancellation or deadline, access denied, a missing bucket, an invalid
// request, and too many parts are not - retrying them wastes the backoff
// and cleanup time on something that will fail exactly the same way
// again.
func isRetryableUploadError(ctx context.Context, err error) bool {
	if err == nil {
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	// An upload-watchdog stall wraps the SDK's own cancellation error
	// (which also matches context.Canceled below), but the caller's
	// context being checked above is still live - this is a retryable
	// stall, not the caller giving up, so it must be classified before
	// the context.Canceled check would otherwise mistake it for one.
	if errors.Is(err, zerrors.ErrUploadBodyStalled) {
		return true
	}
	if errors.Is(err, context.Canceled) {
		return false
	}

	// A joined cleanup-abort failure (see ErrMultipartAbortFailed) must
	// not affect classification: only the transfer error itself does.
	if stripped := transferError(err); stripped != nil {
		err = stripped
	}

	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && nonRetryableAWSCodes[apiErr.ErrorCode()] {
		return false
	}

	if status, ok := httpStatusCode(err); ok {
		switch status {
		case http.StatusTooManyRequests, http.StatusRequestTimeout:
			return true
		}
		if status >= 400 && status < 500 {
			return false
		}
	}

	// feature/s3/manager's uploader has no structured error for this:
	// see Upload's MaxUploadParts check.
	if strings.Contains(err.Error(), "MaxUploadParts") {
		return false
	}

	return true
}

// transferError walks err's tree - through both errors.Join's
// Unwrap() []error and fmt.Errorf's single-cause Unwrap() error - and
// removes any branch matching ErrMultipartAbortFailed (see
// S3ObjectRepository.Upload), returning just the transfer failure
// classification must depend on. The abort branch may be nested under
// other wrapping (e.g. "shard %d: bucket %q: %w"), not only at the
// top level, and may be found arbitrarily deep below a chain of
// unaffected wrapping, which this also leaves untouched when nothing
// below it was removed. err is returned unchanged if it, or nothing
// beneath it, matches.
func transferError(err error) error {
	if err == nil {
		return nil
	}
	switch x := err.(type) {
	case interface{ Unwrap() []error }:
		branches := x.Unwrap()
		kept := make([]error, 0, len(branches))
		for _, b := range branches {
			if errors.Is(b, zerrors.ErrMultipartAbortFailed) {
				continue
			}
			if stripped := transferError(b); stripped != nil {
				kept = append(kept, stripped)
			}
		}
		switch len(kept) {
		case 0:
			return nil
		case 1:
			return kept[0]
		default:
			return errors.Join(kept...)
		}
	case interface{ Unwrap() error }:
		cause := x.Unwrap()
		stripped := transferError(cause)
		if stripped == cause {
			return err
		}
		return stripped
	default:
		return err
	}
}

// httpStatusCode extracts the HTTP status code from an AWS or GCS SDK
// error, if either wraps one.
func httpStatusCode(err error) (int, bool) {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode(), true
	}
	var gErr *googleapi.Error
	if errors.As(err, &gErr) {
		return gErr.Code, true
	}
	return 0, false
}
