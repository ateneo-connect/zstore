package objectstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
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
		{"precondition failed (412)", &googleapi.Error{Code: 412}, true},
		{"range not satisfiable (416)", &googleapi.Error{Code: 416}, true},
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

// TestGCSNotFoundSentinelsArePermanent covers "Missing bucket is not an
// object-absence sentinel" and "GCS sentinel-only missing resource": a
// direct, wrapped or joined object/bucket-not-found sentinel (with no
// Google API status at all) must classify permanent while preserving
// the sentinel and IsNotFound's narrow object-only identity, and a
// sentinel present only beneath a cleanup-marked branch must not make
// the transfer itself permanent.
func TestGCSNotFoundSentinelsArePermanent(t *testing.T) {
	cases := []struct {
		name          string
		err           error
		wantPermanent bool
		wantNotFound  bool
	}{
		{"nil", nil, false, false},
		{"direct object sentinel", storage.ErrObjectNotExist, true, true},
		{"wrapped object sentinel", fmt.Errorf("delete: %w", storage.ErrObjectNotExist), true, true},
		{"joined object sentinel", fmt.Errorf("delete: %w: %w", storage.ErrObjectNotExist, errors.New("detail")), true, true},
		{"repeated wrapping", fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", storage.ErrObjectNotExist)), true, true},
		{"direct bucket sentinel", storage.ErrBucketNotExist, true, false},
		{"wrapped bucket sentinel", fmt.Errorf("delete: %w", storage.ErrBucketNotExist), true, false},
		{"neither sentinel", errors.New("connection reset"), false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			classified := classifyGCSError(c.err)
			if got := errors.Is(classified, ErrPermanent); got != c.wantPermanent {
				t.Errorf("classifyGCSError(%v): errors.Is(_, ErrPermanent) = %v, want %v", c.err, got, c.wantPermanent)
			}
			if got := IsNotFound(classified); got != c.wantNotFound {
				t.Errorf("IsNotFound(classifyGCSError(%v)) = %v, want %v", c.err, got, c.wantNotFound)
			}
			if c.err != nil && !errors.Is(classified, c.err) {
				t.Errorf("classifyGCSError(%v) lost the original cause: %v", c.err, classified)
			}
		})
	}

	t.Run("permanent sentinel beneath a cleanup branch does not classify the transfer", func(t *testing.T) {
		transferErr := errors.New("transient transfer failure")
		cleanupErr := MarkCleanupFailed(fmt.Errorf("abort: %w", storage.ErrObjectNotExist))
		joined := errors.Join(transferErr, cleanupErr)

		if errors.Is(classifyGCSError(joined), ErrPermanent) {
			t.Errorf("a sentinel present only beneath a cleanup branch must not classify the transfer permanent, got: %v", classifyGCSError(joined))
		}
		if !errors.Is(joined, ErrCleanupFailed) {
			t.Error("test setup bug: expected the cleanup branch to still be present")
		}
	})

	t.Run("permanent sentinel outside a cleanup branch still classifies", func(t *testing.T) {
		cleanupErr := MarkCleanupFailed(errors.New("abort failed for an unrelated reason"))
		joined := errors.Join(storage.ErrObjectNotExist, cleanupErr)

		classified := classifyGCSError(joined)
		if !errors.Is(classified, ErrPermanent) {
			t.Errorf("expected the object sentinel outside the cleanup branch to classify permanent, got: %v", classified)
		}
		if !errors.Is(classified, storage.ErrObjectNotExist) {
			t.Error("expected the original sentinel to survive")
		}
	})
}
