package objectstore

import (
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/smithy-go"
)

// nonRetryableS3Codes names S3 error codes that can never succeed by
// retrying the same request unchanged: a permission problem, a bucket
// that doesn't exist, or a malformed request. Not exhaustive - anything
// not listed here falls through to the generic HTTP-status check below.
var nonRetryableS3Codes = map[string]bool{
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

// classifyS3Error marks err permanent (see MarkPermanent) if it carries
// one of S3's non-retryable API codes, an HTTP 4xx status other than
// 408/429, or the SDK's multipart part-limit failure, among its non-
// cleanup nodes (see isPermanentS3 - a failed abort's own branch is
// never consulted). The returned error still carries everything err
// did, including any cleanup branch: only a *PermanentError wrapper may
// be added around the whole thing. nil is returned unchanged.
func classifyS3Error(err error) error {
	if err == nil {
		return nil
	}
	if isPermanentS3(err) {
		return MarkPermanent(err)
	}
	return err
}

// isPermanentS3 reports whether err is a non-retryable S3 failure. It
// walks err's own tree directly (AnyTransferNode), excluding only
// *CleanupError subtrees, rather than classifying a reconstructed
// transfer-only view: transfermanager wraps a failed multipart upload
// as MultipartUploadError{Unwrap() -> errors.Join(abortErr, transferErr)},
// so when abort fails, naively filtering that join first and inspecting
// only the result would discard the MultipartUploadError node itself
// (its sole remaining child) along with it, losing the part-limit rule
// below. Walking and testing each original node as it is visited keeps
// that node available regardless of what else was pruned alongside it.
//
// A known permanent API code takes precedence over HTTP status; an
// unknown or absent API code falls through to HTTP status, then to the
// narrow MaxUploadParts case, in that order - mirroring S3's actual
// request semantics, where the API code is the authoritative
// classification when present. Each precedence step considers only the
// first (outermost) matching node found while walking in the same
// order errors.As would, had it not had to cross into cleanup.
func isPermanentS3(err error) bool {
	if err == nil {
		return false
	}
	var apiErr smithy.APIError
	if AnyTransferNode(err, func(n error) bool {
		a, ok := n.(smithy.APIError)
		if ok {
			apiErr = a
		}
		return ok
	}) && nonRetryableS3Codes[apiErr.ErrorCode()] {
		return true
	}

	if status, ok := s3HTTPStatus(err); ok {
		switch status {
		case http.StatusTooManyRequests, http.StatusRequestTimeout:
			return false
		}
		if status >= 400 && status < 500 {
			return true
		}
	}

	// feature/s3/transfermanager's uploader has no typed error for this:
	// see shouldContinue's MaxUploadParts check in api_op_UploadObject.go.
	// Match the SDK's own wording only on the leaf node that actually
	// carries it (no Unwrap of its own), never on some ancestor's
	// aggregate Error() text - that text also contains every request
	// URL (so the object key) and, once an abort has also failed, the
	// cleanup branch's own text, either of which could coincidentally
	// contain this substring without the upload ever having hit the
	// part limit.
	hasMultipartNode := AnyTransferNode(err, func(n error) bool {
		_, ok := n.(transfermanager.MultipartUploadError)
		return ok
	})
	hasPartLimitLeaf := AnyTransferNode(err, func(n error) bool {
		if _, ok := n.(interface{ Unwrap() error }); ok {
			return false
		}
		if _, ok := n.(interface{ Unwrap() []error }); ok {
			return false
		}
		return strings.HasPrefix(n.Error(), "exceeded total allowed MaxUploadParts")
	})
	if hasMultipartNode && hasPartLimitLeaf {
		return true
	}
	return false
}

// s3HTTPStatus extracts the HTTP status code from the first (outermost)
// non-cleanup node of err that exposes one. Real S3 SDK errors never
// surface a bare *smithyhttp.ResponseError node: the S3 client wraps
// it in *awshttp.ResponseError, then *s3shared.ResponseError, both of
// which embed (rather than merely cause-chain) the inner value and so
// promote its HTTPStatusCode method onto themselves, without promoting
// their own type identity as *smithyhttp.ResponseError. A plain type
// assertion to that concrete type would therefore never match any
// node actually visited for a real error; match the capability
// instead of the concrete type.
func s3HTTPStatus(err error) (int, bool) {
	var status int
	found := AnyTransferNode(err, func(n error) bool {
		sc, ok := n.(interface{ HTTPStatusCode() int })
		if ok {
			status = sc.HTTPStatusCode()
		}
		return ok
	})
	return status, found
}
