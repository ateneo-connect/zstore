package objectstore

import (
	"net/http"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
)

// classifyGCSError marks err permanent (see MarkPermanent) if it wraps a
// *googleapi.Error whose HTTP status is 4xx, other than 408 (request
// timeout) or 429 (too many requests), or carries a direct, wrapped or
// joined storage.ErrObjectNotExist / storage.ErrBucketNotExist sentinel.
// Unknown or network failures, and 408/429/5xx responses, are left
// unmarked for default retry. nil is returned unchanged.
func classifyGCSError(err error) error {
	if err == nil {
		return nil
	}
	if isPermanentGCS(err) {
		return MarkPermanent(err)
	}
	return err
}

// isPermanentGCS walks err's own tree directly (AnyTransferNode),
// excluding only *CleanupError subtrees, the same way isPermanentS3
// does: a permanent cause present only beneath a cleanup-marked branch
// must not make the transfer itself permanent.
func isPermanentGCS(err error) bool {
	if err == nil {
		return false
	}
	return AnyTransferNode(err, isPermanentGCSNode)
}

// isPermanentGCSNode reports whether n itself (not anything it wraps -
// AnyTransferNode already walks that) is a non-retryable GCS failure: a
// bare object/bucket-not-found sentinel, or a *googleapi.Error whose
// HTTP status is 4xx other than 408/429.
func isPermanentGCSNode(n error) bool {
	if n == storage.ErrObjectNotExist || n == storage.ErrBucketNotExist {
		return true
	}
	gErr, ok := n.(*googleapi.Error)
	if !ok {
		return false
	}
	switch gErr.Code {
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false
	}
	return gErr.Code >= 400 && gErr.Code < 500
}
