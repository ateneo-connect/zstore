package service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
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
