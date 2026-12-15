package objectstore

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// uploadBodyInactivityTimeout is the inactivity bound: an upload is
// canceled after this long without a positive read from its request
// body by the HTTP transport (see uploadWatchdogTransport), measured
// from request start, or from the last such read, through response-
// header arrival - including after the body reaches EOF, since
// transport buffering can delay the last real transport read well
// past when the peer actually stopped. Encoder output, manager part-
// buffer fills, zero-byte reads, and elapsed transfer age are not
// progress. A var, not a const, so tests can shorten it instead of
// waiting out the real 60 seconds.
var uploadBodyInactivityTimeout = 60 * time.Second

// uploadWatchdogKey is the context key an Upload call sets (via
// newUploadWatchdogContext) before issuing any HTTP request, so the
// shared uploadWatchdogTransport - wrapped around both the S3 and GCS
// HTTP clients, see NewUploadGuardedTransport - knows to apply the
// inactivity guard to that request's body and which call's context to
// cancel on expiry. A request without this value (a download, a
// delete, any non-upload operation) passes through unguarded: the
// watchdog is upload-only.
type uploadWatchdogKey struct{}

// newUploadWatchdogContext derives a cancelable-with-cause context
// from ctx, carrying a watchdog value for that same cancel function,
// for an Upload call to pass to its SDK operation. The returned
// cancel must be called unconditionally (e.g. via defer cancel(nil))
// once the operation returns, to release the context regardless of
// outcome - calling it after the context is already canceled is a
// no-op. Caller cancellation of ctx itself always takes priority:
// it propagates to the derived context the same way any parent
// cancellation would, independent of this watchdog.
func newUploadWatchdogContext(ctx context.Context) (context.Context, context.CancelCauseFunc) {
	cancelable, cancel := context.WithCancelCause(ctx)
	guarded := context.WithValue(cancelable, uploadWatchdogKey{}, cancel)
	return guarded, cancel
}

// isUploadBodyStall reports whether ctx (one newUploadWatchdogContext
// derived) was canceled specifically by its own watchdog expiring, as
// opposed to the caller's own cancellation propagating down from a
// parent context - the internally generated cancellation must never
// be mistaken for the caller's.
func isUploadBodyStall(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), zerrors.ErrUploadBodyStalled)
}

// uploadWatchdogTransport applies newUploadWatchdogContext's
// inactivity guard to any request whose context carries a watchdog
// value, and passes every other request straight through unchanged.
// Shared by the S3 and GCS HTTP clients (see NewUploadGuardedTransport),
// so this one transport is also responsible for synchronizing nothing
// itself: each request gets its own timer and body wrapper, and two
// requests never share either.
type uploadWatchdogTransport struct {
	base http.RoundTripper
}

func (t *uploadWatchdogTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cancel, ok := req.Context().Value(uploadWatchdogKey{}).(context.CancelCauseFunc)
	if !ok || req.Body == nil {
		return t.base.RoundTrip(req)
	}

	timer := time.AfterFunc(uploadBodyInactivityTimeout, func() {
		cancel(zerrors.ErrUploadBodyStalled)
	})
	req.Body = &watchdogBody{ReadCloser: req.Body, timer: timer}

	resp, err := t.base.RoundTrip(req)
	// Stop on every exit path - success or error - including after
	// the body reached EOF: the timer stays armed through EOF until
	// RoundTrip actually returns, so a server that stops responding
	// after receiving every byte still trips the guard (see the "Last
	// body bytes do not disable the guard" scenario).
	timer.Stop()
	return resp, err
}

// watchdogBody wraps one request's Body, resetting its owning timer
// only when a Read supplies n > 0 bytes to the transport - never on
// EOF, a zero-byte read, or any other transport-internal activity.
type watchdogBody struct {
	io.ReadCloser
	timer *time.Timer
}

func (b *watchdogBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.timer.Reset(uploadBodyInactivityTimeout)
	}
	return n, err
}

// NewUploadGuardedTransport wraps NewTimeoutTransport with the shared
// upload-inactivity watchdog, preserving the existing dial/TLS/
// response-header limits. Used for both the S3 and GCS HTTP clients;
// a request that never carries a watchdog value (anything other than
// an Upload call) passes through exactly as before.
func NewUploadGuardedTransport() http.RoundTripper {
	return &uploadWatchdogTransport{base: NewTimeoutTransport()}
}
