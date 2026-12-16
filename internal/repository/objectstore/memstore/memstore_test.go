package memstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

func TestDeletePrefix_RejectsMissingTrailingSlash(t *testing.T) {
	s := New("bucket", "s3")
	s.Put("data/file/shard_0", []byte("x"))

	if err := s.DeletePrefix(context.Background(), "data/file"); err == nil {
		t.Fatal("DeletePrefix without a trailing slash: expected an error, got nil")
	}
	if !s.Has("data/file/shard_0") {
		t.Fatal("DeletePrefix without a trailing slash must not delete anything")
	}
}

func TestDeletePrefix_DeletesMatchingKeys(t *testing.T) {
	s := New("bucket", "s3")
	s.Put("data/file/shard_0", []byte("x"))
	s.Put("data/file/shard_1", []byte("y"))
	s.Put("data/other/shard_0", []byte("z"))

	if err := s.DeletePrefix(context.Background(), "data/file/"); err != nil {
		t.Fatalf("DeletePrefix: %v", err)
	}
	if s.Has("data/file/shard_0") || s.Has("data/file/shard_1") {
		t.Error("expected keys under the prefix to be deleted")
	}
	if !s.Has("data/other/shard_0") {
		t.Error("expected a sibling key outside the prefix to survive")
	}
}

// TestMemstoreErrorClassification covers "In-memory local
// classification": a missing object or invalid range/prefix is
// permanent, while an injected bucket/key outage remains unmarked for
// default retry.
func TestMemstoreErrorClassification(t *testing.T) {
	s := New("bucket", "s3")
	s.Put("data/file/shard_0", []byte("hello"))

	t.Run("missing object on Download", func(t *testing.T) {
		err := s.Download(context.Background(), "no-such-key", &discardWriterAt{})
		if !errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("Download of a missing key: expected ErrPermanent, got %v", err)
		}
	})

	t.Run("missing object on OpenReader", func(t *testing.T) {
		_, _, err := s.OpenReader(context.Background(), "no-such-key", 0, 1)
		if !errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("OpenReader of a missing key: expected ErrPermanent, got %v", err)
		}
	})

	t.Run("invalid range on OpenReader", func(t *testing.T) {
		_, _, err := s.OpenReader(context.Background(), "data/file/shard_0", -1, 1)
		if !errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("OpenReader with an out-of-bounds offset: expected ErrPermanent, got %v", err)
		}
	})

	t.Run("invalid prefix on DeletePrefix", func(t *testing.T) {
		err := s.DeletePrefix(context.Background(), "data/file")
		if !errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("DeletePrefix without a trailing slash: expected ErrPermanent, got %v", err)
		}
	})

	t.Run("bucket outage stays unmarked", func(t *testing.T) {
		s.SetFailing(true)
		defer s.SetFailing(false)
		_, err := s.Upload(context.Background(), "data/file/shard_0", strings.NewReader("x"))
		if errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("a bucket outage must not be marked permanent, got %v", err)
		}
	})

	t.Run("key fault stays unmarked", func(t *testing.T) {
		s.FailKey("data/file/shard_0", true)
		defer s.FailKey("data/file/shard_0", false)
		err := s.Download(context.Background(), "data/file/shard_0", &discardWriterAt{})
		if errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("an injected key fault must not be marked permanent, got %v", err)
		}
	})
}

// TestMemstoreUploadPreservesReaderCauses covers the reader-failure half
// of "In-memory local classification": Upload must preserve whatever
// neutral marker or context cause the supplied reader itself returns,
// without adding or losing any SDK-style interpretation based on the
// fake's storage-type label.
func TestMemstoreUploadPreservesReaderCauses(t *testing.T) {
	t.Run("unclassified reader failure stays unmarked", func(t *testing.T) {
		s := New("bucket", "gcs")
		cause := errors.New("boom")
		_, err := s.Upload(context.Background(), "k", &errReader{err: cause})
		if !errors.Is(err, cause) {
			t.Errorf("expected the reader's own cause to survive, got %v", err)
		}
		if errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("an unclassified reader failure must not become permanent, got %v", err)
		}
	})

	t.Run("reader's own permanent marker survives", func(t *testing.T) {
		s := New("bucket", "s3")
		cause := objectstore.MarkPermanent(errors.New("boom"))
		_, err := s.Upload(context.Background(), "k", &errReader{err: cause})
		if !errors.Is(err, objectstore.ErrPermanent) {
			t.Errorf("expected the reader's own permanent marker to survive, got %v", err)
		}
	})

	t.Run("context cancellation survives", func(t *testing.T) {
		s := New("bucket", "s3")
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := s.Upload(ctx, "k", &errReader{err: context.Canceled})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled to survive, got %v", err)
		}
	})
}

type errReader struct{ err error }

func (r *errReader) Read(p []byte) (int, error) { return 0, r.err }

type discardWriterAt struct{}

func (discardWriterAt) WriteAt(p []byte, off int64) (int, error) { return len(p), nil }
