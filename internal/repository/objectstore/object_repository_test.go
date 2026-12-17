package objectstore

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// negativeSizeReader counts Read calls, so a test can assert a
// repository's Upload rejects a negative size before ever reading the
// body.
type negativeSizeReader struct{ reads int }

func (r *negativeSizeReader) Read(p []byte) (int, error) {
	r.reads++
	return 0, io.EOF
}

// TestUploadOptionsRejectNegativeSize covers "Invalid size is rejected"
// for S3 and GCS: a negative Size must fail permanently before the
// repository reads the source, starts a backend request, or stores
// anything - exercised against a fake backend that fails the test if it
// ever receives any request at all.
func TestUploadOptionsRejectNegativeSize(t *testing.T) {
	size := int64(-1)

	t.Run("S3", func(t *testing.T) {
		handler := func(w http.ResponseWriter, r *http.Request) {
			t.Fatalf("unexpected backend request for a negative size: %s %s", r.Method, r.URL)
		}
		client, _ := newTestS3Client(t, http.HandlerFunc(handler))
		repo := NewS3ObjectRepository(client, "test-bucket")

		reader := &negativeSizeReader{}
		_, err := repo.Upload(context.Background(), "key", reader, UploadOptions{Size: &size})
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("expected ErrPermanent, got %v", err)
		}
		if reader.reads != 0 {
			t.Errorf("expected no read before the negative-size check, got %d reads", reader.reads)
		}
	})

	t.Run("GCS", func(t *testing.T) {
		handler := func(w http.ResponseWriter, r *http.Request) {
			t.Fatalf("unexpected backend request for a negative size: %s %s", r.Method, r.URL)
		}
		srv := httptest.NewServer(http.HandlerFunc(handler))
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		reader := &negativeSizeReader{}
		_, err := repo.Upload(context.Background(), "key", reader, UploadOptions{Size: &size})
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("expected ErrPermanent, got %v", err)
		}
		if reader.reads != 0 {
			t.Errorf("expected no read before the negative-size check, got %d reads", reader.reads)
		}
	})
}
