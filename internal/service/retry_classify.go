package service

import (
	"context"
	"errors"

	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// isRetryableUploadError reports whether a failed upload attempt's error
// might succeed on a later attempt. ctx is the caller's own context, not
// any derived context the attempt itself may have cancelled on failure:
// classification must tell "the caller gave up" apart from a repository's
// own transfer failure.
//
// This looks at nothing provider-specific: every S3/GCS/SDK detail (error
// codes, HTTP status, multipart types) is classified into
// objectstore.ErrPermanent or objectstore.ErrCleanupFailed inside the
// repository that returned the error, before it ever reaches here. This
// function only ever inspects those two neutral markers, the upload-body
// stall sentinel (zerrors.ErrUploadBodyStalled, set by the repository's
// own watchdog), and the standard library's context errors.
//
// err's cleanup-free transfer view (objectstore.TransferErrorView) is
// classified, not err itself: a denied or stalled best-effort cleanup
// (e.g. a multipart abort) must never change whether the transfer error
// that triggered it is retried. A stall is checked before cancellation,
// since the watchdog's own stall wraps the SDK's own cancellation error,
// which would otherwise be mistaken for the caller's.
func isRetryableUploadError(ctx context.Context, err error) bool {
	if err == nil {
		return true
	}
	if ctx.Err() != nil {
		return false
	}

	view := objectstore.TransferErrorView(err)
	if errors.Is(view, zerrors.ErrUploadBodyStalled) {
		return true
	}
	if errors.Is(view, context.Canceled) {
		return false
	}
	if errors.Is(view, objectstore.ErrPermanent) {
		return false
	}
	return true
}
