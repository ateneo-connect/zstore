package objectstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/api/googleapi"
)

// TestGCSUploadErrorClassification covers "GCS status classification":
// 4xx except 408/429 is permanent, 408/429/5xx and unknown/network
// errors remain unmarked - moved from service's
// TestIsRetryableUploadError and expanded.
func TestGCSUploadErrorClassification(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		permanent bool
	}{
		{"forbidden (403)", &googleapi.Error{Code: 403}, true},
		{"not found (404)", &googleapi.Error{Code: 404}, true},
		{"bad request (400)", &googleapi.Error{Code: 400}, true},
		{"request timeout (408)", &googleapi.Error{Code: 408}, false},
		{"too many requests (429)", &googleapi.Error{Code: 429}, false},
		{"server error (500)", &googleapi.Error{Code: 500}, false},
		{"service unavailable (503)", &googleapi.Error{Code: 503}, false},
		{"wrapped forbidden", fmt.Errorf("upload: %w", &googleapi.Error{Code: 403}), true},
		{"unknown/network error", errors.New("connection reset by peer"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isPermanentGCS(c.err); got != c.permanent {
				t.Errorf("isPermanentGCS(%v) = %v, want %v", c.err, got, c.permanent)
			}
			classified := classifyGCSError(c.err)
			if got := errors.Is(classified, ErrPermanent); got != c.permanent {
				t.Errorf("classifyGCSError(%v): errors.Is(_, ErrPermanent) = %v, want %v", c.err, got, c.permanent)
			}
			if !errors.Is(classified, c.err) {
				t.Errorf("classifyGCSError(%v) lost the original cause: %v", c.err, classified)
			}
		})
	}
}

// TestGCSUploadClassifiesCopyAndCommitFailures covers "GCS copy and
// commit errors are transfer failures": both a copy failure and a
// finalizing Close failure must classify as ordinary transfer
// failures, never as ErrCleanupFailed - GCS has no separate cleanup
// operation of its own. Driven through the repository's real Upload
// (via the newWriter seam, substituting a fake writer) rather than
// calling uploadViaWriter and classifyGCSError directly, so the test
// sees the error Upload itself actually returns.
func TestGCSUploadClassifiesCopyAndCommitFailures(t *testing.T) {
	t.Run("copy failure", func(t *testing.T) {
		writer := &fakeGCSWriter{}
		repo := &GCSObjectRepository{bucketName: "test-bucket", newWriter: func(ctx context.Context, key string) gcsWriter { return writer }}

		_, err := repo.Upload(context.Background(), "test-key", errorReader{&googleapi.Error{Code: 403}}, UploadOptions{})
		if err == nil {
			t.Fatal("expected a copy error")
		}
		if writer.closed {
			t.Error("Close must not be called after a copy error")
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("expected the 403 copy failure to classify permanent, got: %v", err)
		}
		if errors.Is(err, ErrCleanupFailed) {
			t.Errorf("a copy failure must never be marked ErrCleanupFailed, got: %v", err)
		}
	})

	t.Run("commit (Close) failure", func(t *testing.T) {
		writer := &fakeGCSWriter{closeErr: &googleapi.Error{Code: 403}}
		repo := &GCSObjectRepository{bucketName: "test-bucket", newWriter: func(ctx context.Context, key string) gcsWriter { return writer }}

		_, err := repo.Upload(context.Background(), "test-key", strings.NewReader("hello"), UploadOptions{})
		if err == nil {
			t.Fatal("expected a Close error")
		}
		if !writer.closed {
			t.Error("expected Close to have been called")
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("expected the 403 commit failure to classify permanent, got: %v", err)
		}
		if errors.Is(err, ErrCleanupFailed) {
			t.Errorf("a commit failure must never be marked ErrCleanupFailed, got: %v", err)
		}
	})
}
