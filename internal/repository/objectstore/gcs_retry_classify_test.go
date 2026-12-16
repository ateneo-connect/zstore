package objectstore

import (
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
// operation of its own.
func TestGCSUploadClassifiesCopyAndCommitFailures(t *testing.T) {
	t.Run("copy failure", func(t *testing.T) {
		writer := &fakeGCSWriter{}
		canceled := false
		err := uploadViaWriter(writer, errorReader{&googleapi.Error{Code: 403}}, func() { canceled = true })
		if err == nil {
			t.Fatal("expected a copy error")
		}
		if writer.closed {
			t.Error("Close must not be called after a copy error")
		}
		if !canceled {
			t.Error("expected the writer's context to be canceled")
		}
		classified := classifyGCSError(err)
		if !errors.Is(classified, ErrPermanent) {
			t.Errorf("expected the 403 copy failure to classify permanent, got: %v", classified)
		}
		if errors.Is(classified, ErrCleanupFailed) {
			t.Errorf("a copy failure must never be marked ErrCleanupFailed, got: %v", classified)
		}
	})

	t.Run("commit (Close) failure", func(t *testing.T) {
		writer := &fakeGCSWriter{closeErr: &googleapi.Error{Code: 403}}
		err := uploadViaWriter(writer, strings.NewReader("hello"), func() {})
		if err == nil {
			t.Fatal("expected a Close error")
		}
		if !writer.closed {
			t.Error("expected Close to have been called")
		}
		classified := classifyGCSError(err)
		if !errors.Is(classified, ErrPermanent) {
			t.Errorf("expected the 403 commit failure to classify permanent, got: %v", classified)
		}
		if errors.Is(classified, ErrCleanupFailed) {
			t.Errorf("a commit failure must never be marked ErrCleanupFailed, got: %v", classified)
		}
	})
}
