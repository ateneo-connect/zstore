package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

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
		{"deadline exceeded", context.DeadlineExceeded, false},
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
		{"gcs server error", &googleapi.Error{Code: 500}, true},
		{"plain network-ish error", errors.New("connection reset by peer"), true},
		{"stall error", fmt.Errorf("shard 3: write stalled for 1m0s"), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isRetryableUploadError(c.err); got != c.want {
				t.Errorf("isRetryableUploadError(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}
