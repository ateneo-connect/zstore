package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
)

// TestIsRetryableUploadError covers "Permanent versus transient errors"
// and the stall/cancellation cases using only neutral markers and
// standard-library wrappers: provider rows (S3 API codes/HTTP status,
// GCS status) moved to TestS3UploadErrorClassification and
// TestGCSUploadErrorClassification in internal/repository/objectstore,
// where the repository that actually produces those shapes now
// classifies them.
func TestIsRetryableUploadError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, true},
		{"caller cancellation", context.Canceled, false},
		{"deadline exceeded (not the caller's)", context.DeadlineExceeded, true},
		{"wrapped cancellation", fmt.Errorf("shard 0: %w", context.Canceled), false},
		{"neutral permanent marker", objectstore.MarkPermanent(errors.New("simulated access denied")), false},
		{"wrapped neutral permanent marker", fmt.Errorf("shard 2: bucket %q: %w", "b", objectstore.MarkPermanent(errors.New("simulated access denied"))), false},
		{"plain network-ish error", errors.New("connection reset by peer"), true},
		{"stall error", fmt.Errorf("shard 3: write stalled for 1m0s"), true},
		{"upload body stall wrapping cancellation", fmt.Errorf("%w: %w", zerrors.ErrUploadBodyStalled, context.Canceled), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isRetryableUploadError(context.Background(), c.err); got != c.want {
				t.Errorf("isRetryableUploadError(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}

// TestIsRetryableUploadError_CallerContextDoneIsNeverRetryable covers the
// other half of C2: once the caller's own context is done, every error is
// non-retryable, regardless of what it is - the attempt can never run
// again regardless of whether this particular error looks transient.
func TestIsRetryableUploadError_CallerContextDoneIsNeverRetryable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := isRetryableUploadError(ctx, errors.New("connection reset by peer")); got {
		t.Error("expected non-retryable once the caller's context is done, got retryable")
	}
}

// TestGoldfish_DialTimeoutIsRetryable covers C2: a network dial timeout
// (net's i/o timeout, which errors.Is(context.DeadlineExceeded)) must not
// be classified as if it were the caller's own deadline - the caller's
// context here is still live; only a short-lived context local to the
// dial itself times out, the way a transport's own dial/response-header
// timeout would.
func TestGoldfish_DialTimeoutIsRetryable(t *testing.T) {
	callerCtx := context.Background()

	dialCtx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	time.Sleep(time.Millisecond)
	_, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", "127.0.0.1:1")
	if err == nil {
		t.Skip("dial unexpectedly succeeded")
	}
	t.Logf("dial error: %v (%T)", err, err)
	if !isRetryableUploadError(callerCtx, err) {
		t.Fatalf("dial timeout %q classified as non-retryable", err)
	}
}

// stallingRepo always returns the exact error shape a repository's
// Upload returns on a watchdog expiry: ErrUploadBodyStalled wrapping
// the transfer's own cancellation cause, which also matches
// context.Canceled - see TestIsRetryableUploadError's "upload body
// stall" case.
type stallingRepo struct {
	*memstore.Store
	calls int32
}

func (r *stallingRepo) Upload(ctx context.Context, key string, rd io.Reader, options objectstore.UploadOptions) (string, error) {
	atomic.AddInt32(&r.calls, 1)
	io.Copy(io.Discard, rd)
	return "", fmt.Errorf("%w: %w", zerrors.ErrUploadBodyStalled, context.Canceled)
}

// TestUploadStallWithLiveCallerIsRetried covers "Stall with a live
// caller is retried": an upload attempt that ends with the stall
// error while the caller's own context is still live must be
// classified retryable and get the existing bounded number of
// whole-upload attempts, even though the stall error also matches
// context.Canceled.
func TestUploadStallWithLiveCallerIsRetried(t *testing.T) {
	registry := placement.NewBucketRegistry()
	repo := &stallingRepo{Store: memstore.New("bucket-a", "s3")}
	if err := registry.RegisterBucket("bucket-a", repo); err != nil {
		t.Fatal(err)
	}
	fs := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })

	src := tempFileWithData(t, makeTestData(700))
	err := fs.UploadFile(context.Background(), "unittest/stall-retry.bin", src, UploadParams{DataShards: 1, ParityShards: 1, BlockSize: 16})
	if !errors.Is(err, zerrors.ErrUploadBodyStalled) {
		t.Fatalf("UploadFile err = %v, want it to wrap ErrUploadBodyStalled", err)
	}
	// Each attempt uploads both shards (data=1, parity=1) to the one
	// registered bucket before failing, so a single attempt calls
	// Upload at most twice; more than that proves a second whole-
	// upload attempt happened - the live-caller stall was retried
	// instead of ending the upload on its first failure.
	if calls := atomic.LoadInt32(&repo.calls); calls <= 2 {
		t.Errorf("repository Upload called %d times, want more than 2: only one attempt ran; a live-caller stall must be retried (uploadRetryLimit=%d)", calls, uploadRetryLimit)
	}
}

// TestTransferRetryClassificationUsesOnlyNeutralMarkers covers
// "Permanent versus transient errors" end to end through the neutral
// classifier: a repository-marked permanent failure stops retries, and
// an unmarked failure (even one that looks like a provider error by
// coincidence of text) stays retryable.
func TestTransferRetryClassificationUsesOnlyNeutralMarkers(t *testing.T) {
	live := context.Background()
	if isRetryableUploadError(live, objectstore.MarkPermanent(errors.New("boom"))) {
		t.Error("a repository-marked permanent error must not be retryable")
	}
	if !isRetryableUploadError(live, errors.New("AccessDenied: looks like an S3 error but carries no marker")) {
		t.Error("an error with no neutral marker must stay retryable regardless of its text")
	}
}

// TestTransferRetryClassificationCleanupOnlyDefaultsToRetry covers
// "Cleanup-only trees and cleanup-local markers": when every branch of
// an error is cleanup-marked, its empty transfer view must default to
// retryable with a live caller.
func TestTransferRetryClassificationCleanupOnlyDefaultsToRetry(t *testing.T) {
	err := objectstore.MarkCleanupFailed(errors.New("abort denied"))
	if !isRetryableUploadError(context.Background(), err) {
		t.Errorf("a cleanup-only error must default to retryable, got non-retryable for %v", err)
	}
}

// TestTransferRetryClassificationIgnoresCleanupCancellation covers
// "Cleanup cancellation cannot cancel the transfer classification": a
// transient transfer error joined with a cleanup-marked cancellation,
// deadline, or permanent error must still classify as retryable with a
// live caller - classification must consult only the cleanup-free
// transfer view, never the unfiltered error, when testing for
// ErrPermanent (a cleanup-local permanent marker, e.g. the abort
// itself being denied with AccessDenied, must not be mistaken for the
// transfer being permanent).
func TestTransferRetryClassificationIgnoresCleanupCancellation(t *testing.T) {
	transferCause := errors.New("transient network failure")
	cleanupCauses := []error{
		context.Canceled,
		context.DeadlineExceeded,
		objectstore.MarkPermanent(errors.New("simulated AccessDenied on abort")),
	}
	for _, cleanupCause := range cleanupCauses {
		err := errors.Join(transferCause, objectstore.MarkCleanupFailed(cleanupCause))
		if !isRetryableUploadError(context.Background(), err) {
			t.Errorf("cleanup-local %v must not stop retries for a transient transfer error, got non-retryable for %v", cleanupCause, err)
		}
	}
}

// TestTransferRetryClassificationPreservesNestedTransferCause covers
// "Nested cleanup does not hide a permanent transfer cause": a
// permanent-marked or canceled transfer error nested alongside a
// cleanup-marked transient, stall-marked, or permanent-marked error,
// under both single-cause and joined wrappers and both branch orders,
// must still stop retries. A cleanup-local stall marker is the
// counterpart of TestTransferRetryClassificationIgnoresCleanupCancellation's
// cleanup-local permanent marker: classification must consult only
// the transfer view for ErrUploadBodyStalled too, never the
// unfiltered error, or an unrelated cleanup-side stall would
// incorrectly make a canceled or permanent transfer retryable.
func TestTransferRetryClassificationPreservesNestedTransferCause(t *testing.T) {
	permanentTransfer := objectstore.MarkPermanent(errors.New("permanent transfer failure"))
	canceledTransfer := fmt.Errorf("transfer: %w", context.Canceled)
	cleanupTransient := objectstore.MarkCleanupFailed(errors.New("cleanup is merely transient"))
	cleanupStall := objectstore.MarkCleanupFailed(fmt.Errorf("%w: abort stalled", zerrors.ErrUploadBodyStalled))
	cleanupPermanent := objectstore.MarkCleanupFailed(objectstore.MarkPermanent(errors.New("simulated AccessDenied on abort")))

	cases := []error{
		errors.Join(permanentTransfer, cleanupTransient),
		errors.Join(cleanupTransient, permanentTransfer),
		fmt.Errorf("shard 0: %w", errors.Join(permanentTransfer, cleanupTransient)),
		errors.Join(permanentTransfer, cleanupStall),
		errors.Join(cleanupStall, permanentTransfer),
		errors.Join(permanentTransfer, cleanupPermanent),
		errors.Join(canceledTransfer, cleanupStall),
		errors.Join(cleanupStall, canceledTransfer),
		errors.Join(canceledTransfer, cleanupPermanent),
	}
	for i, err := range cases {
		if isRetryableUploadError(context.Background(), err) {
			t.Errorf("case %d: a nested permanent or canceled transfer cause must stop retries despite the cleanup-local marker, got retryable for %v", i, err)
		}
	}
}

// TestTransferRetryClassificationPreservesStallMarker covers "Watchdog
// cancellation retains its meaning": a transfer stall marker wrapping
// cancellation and a cleanup-marked failure stays retryable with a
// live caller, but caller cancellation itself still takes priority.
// It also covers "Cleanup-only trees and cleanup-local markers"
// directly: a cleanup-local stall marker must never override an
// actually-canceled or actually-permanent transfer, so the stall
// check (like the permanent check) must consult only the cleanup-free
// transfer view, never the unfiltered error.
func TestTransferRetryClassificationPreservesStallMarker(t *testing.T) {
	stallWithCleanup := fmt.Errorf("%w: %w", zerrors.ErrUploadBodyStalled,
		errors.Join(context.Canceled, objectstore.MarkCleanupFailed(errors.New("abort denied"))))

	if !isRetryableUploadError(context.Background(), stallWithCleanup) {
		t.Errorf("a stall marker must stay retryable with a live caller, got non-retryable for %v", stallWithCleanup)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if isRetryableUploadError(canceledCtx, stallWithCleanup) {
		t.Error("caller cancellation must take priority over a stall marker")
	}

	canceledTransfer := fmt.Errorf("transfer: %w", context.Canceled)
	cleanupStall := objectstore.MarkCleanupFailed(fmt.Errorf("%w: abort stalled", zerrors.ErrUploadBodyStalled))
	if isRetryableUploadError(context.Background(), errors.Join(canceledTransfer, cleanupStall)) {
		t.Error("a cleanup-local stall marker must not override an actually-canceled transfer")
	}

	permanentTransfer := objectstore.MarkPermanent(errors.New("permanent transfer failure"))
	cleanupPermanent := objectstore.MarkCleanupFailed(objectstore.MarkPermanent(errors.New("simulated AccessDenied on abort")))
	if isRetryableUploadError(context.Background(), errors.Join(permanentTransfer, cleanupPermanent)) {
		t.Error("a cleanup-local permanent marker must not override an actually-permanent transfer")
	}
}
