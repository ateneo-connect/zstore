package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
	"google.golang.org/api/googleapi"
)

func responseError(status int) error {
	return &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      errors.New("http error"),
	}
}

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
		{"access denied", &smithy.GenericAPIError{Code: "AccessDenied"}, false},
		{"no such bucket", &smithy.GenericAPIError{Code: "NoSuchBucket"}, false},
		{"invalid request", &smithy.GenericAPIError{Code: "InvalidRequest"}, false},
		{"wrapped access denied", fmt.Errorf("shard 2: bucket %q: %w", "b", &smithy.GenericAPIError{Code: "AccessDenied"}), false},
		{"too many parts", errors.New("exceeded total allowed S3 limit MaxUploadParts (10000). Adjust PartSize to fit in this limit"), false},
		{"throttled (429)", responseError(http.StatusTooManyRequests), true},
		{"request timeout (408)", responseError(http.StatusRequestTimeout), true},
		{"bad request (400)", responseError(http.StatusBadRequest), false},
		{"forbidden (403)", responseError(http.StatusForbidden), false},
		{"server error (500)", responseError(http.StatusInternalServerError), true},
		{"service unavailable (503)", responseError(http.StatusServiceUnavailable), true},
		{"gcs forbidden", &googleapi.Error{Code: 403}, false},
		{"gcs not found", &googleapi.Error{Code: 404}, false},
		{"gcs server error", &googleapi.Error{Code: 500}, true},
		{"plain network-ish error", errors.New("connection reset by peer"), true},
		{"stall error", fmt.Errorf("shard 3: write stalled for 1m0s"), true},
		{"upload body stall wrapping the SDK's own cancellation", fmt.Errorf("%w: %w", zerrors.ErrUploadBodyStalled,
			&smithy.OperationError{ServiceID: "S3", OperationName: "PutObject", Err: &smithy.CanceledError{Err: context.Canceled}}), true},
		{"smithy OperationError wrapping a 403", &smithy.OperationError{ServiceID: "S3", OperationName: "PutObject", Err: responseError(http.StatusForbidden)}, false},
		{"smithy OperationError wrapping a 500", &smithy.OperationError{ServiceID: "S3", OperationName: "PutObject", Err: responseError(http.StatusInternalServerError)}, true},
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
// the SDK's own cancellation error, which also matches
// context.Canceled - see TestIsRetryableUploadError's "upload body
// stall" case.
type stallingRepo struct {
	*memstore.Store
	calls int32
}

func (r *stallingRepo) Upload(ctx context.Context, key string, rd io.Reader) (string, error) {
	atomic.AddInt32(&r.calls, 1)
	io.Copy(io.Discard, rd)
	sdkErr := &smithy.OperationError{ServiceID: "S3", OperationName: "PutObject", Err: &smithy.CanceledError{Err: context.Canceled}}
	return "", fmt.Errorf("%w: %w", zerrors.ErrUploadBodyStalled, sdkErr)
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
