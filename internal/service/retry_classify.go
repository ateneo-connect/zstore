package service

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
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
// might succeed on a later attempt. Network errors, stalls and timeouts
// (see stallGuardReader/stallGuardWriter, which report a plain error,
// not one of the types checked here), throttling and server (5xx)
// errors are retryable. Access denied, a missing bucket, an invalid
// request, too many parts, and the caller's own cancellation are not -
// retrying them wastes the backoff and cleanup time on something that
// will fail exactly the same way again.
func isRetryableUploadError(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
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
