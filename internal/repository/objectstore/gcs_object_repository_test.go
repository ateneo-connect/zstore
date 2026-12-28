package objectstore

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
)

// fakeGCSWriter stands in for *storage.Writer: Write always reports success
// (matching the SDK's documented behavior for data within one ChunkSize of
// the end), and the real result of the upload only shows up on Close.
type fakeGCSWriter struct {
	closeErr error
	closed   bool
	written  []byte
}

func (w *fakeGCSWriter) Write(p []byte) (int, error) {
	w.written = append(w.written, p...)
	return len(p), nil
}

func (w *fakeGCSWriter) Close() error {
	w.closed = true
	return w.closeErr
}

func TestUploadViaWriter_CloseErrorIsReported(t *testing.T) {
	writer := &fakeGCSWriter{closeErr: errors.New("commit failed")}
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := uploadViaWriter(writer, strings.NewReader("hello"), cancel)
	if err == nil {
		t.Fatal("expected an error when Close fails, got nil")
	}
	if !writer.closed {
		t.Error("expected Close to have been called")
	}
}

func TestUploadViaWriter_SucceedsAndCommits(t *testing.T) {
	writer := &fakeGCSWriter{}
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := uploadViaWriter(writer, strings.NewReader("hello"), cancel); err != nil {
		t.Fatalf("uploadViaWriter: %v", err)
	}
	if string(writer.written) != "hello" {
		t.Errorf("written = %q, want %q", writer.written, "hello")
	}
	if !writer.closed {
		t.Error("expected Close to have been called")
	}
}

func TestUploadViaWriter_CopyErrorCancelsInsteadOfClosing(t *testing.T) {
	writer := &fakeGCSWriter{}
	canceled := false
	cancel := context.CancelFunc(func() { canceled = true })

	err := uploadViaWriter(writer, errorReader{errors.New("read failed")}, cancel)
	if err == nil {
		t.Fatal("expected an error when the copy fails, got nil")
	}
	if writer.closed {
		t.Error("Close must not be called after a copy error: it would commit a partial object")
	}
	if !canceled {
		t.Error("expected the writer's context to be canceled after a copy error")
	}
}

type errorReader struct{ err error }

func (r errorReader) Read(p []byte) (int, error) { return 0, r.err }

// TestGCSUploadAcceptsKnownSize covers "Other providers accept the size
// option" and "Empty and unknown are distinct inputs" for GCS: a known
// positive size, a known zero size, and an absent size all leave the
// stored bytes, success path, and source-error identity unchanged -
// GCS's writer seam needs no size hint to tune anything.
func TestGCSUploadAcceptsKnownSize(t *testing.T) {
	known := int64(5)
	zero := int64(0)
	cases := []struct {
		name string
		size *int64
		body string
	}{
		{"known positive", &known, "hello"},
		{"known zero (empty body)", &zero, ""},
		{"absent", nil, "hello"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			writer := &fakeGCSWriter{}
			repo := &GCSObjectRepository{bucketName: "test-bucket", newWriter: func(ctx context.Context, key string) gcsWriter { return writer }}

			loc, err := repo.Upload(context.Background(), "test-key", strings.NewReader(c.body), UploadOptions{Size: c.size})
			if err != nil {
				t.Fatalf("Upload: %v", err)
			}
			if loc != "test-bucket/test-key" {
				t.Errorf("location = %q, want %q", loc, "test-bucket/test-key")
			}
			if string(writer.written) != c.body {
				t.Errorf("written = %q, want %q", writer.written, c.body)
			}
			if !writer.closed {
				t.Error("expected Close to have been called")
			}
		})
	}

	t.Run("source error identity survives a known size", func(t *testing.T) {
		writer := &fakeGCSWriter{}
		repo := &GCSObjectRepository{bucketName: "test-bucket", newWriter: func(ctx context.Context, key string) gcsWriter { return writer }}
		cause := errors.New("boom")

		_, err := repo.Upload(context.Background(), "test-key", errorReader{cause}, UploadOptions{Size: &known})
		if !errors.Is(err, cause) {
			t.Errorf("expected the reader's own cause to survive, got %v", err)
		}
	})
}

// TestGCSOpenReaderReportsObjectSize covers "Ranged read reports full
// object size": OpenReader must return the full object size from the
// range reader's Attrs.Size field (not the deprecated Size method) and
// a reader limited to the requested range.
func TestGCSOpenReaderReportsObjectSize(t *testing.T) {
	body := "the twenty bytes!!!!"
	if len(body) != 20 {
		t.Fatalf("test setup bug: body is %d bytes, want 20", len(body))
	}
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 36-55/116")
		w.Header().Set("Accept-Ranges", "bytes")
		w.WriteHeader(http.StatusPartialContent)
		io.WriteString(w, body)
	}
	srv := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(srv.Close)
	client := newTestGCSClient(t, srv.URL, nil)
	repo := NewGCSObjectRepository(client, "test-bucket")

	rc, total, err := repo.OpenReader(context.Background(), "test-key", 36, 20)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	defer rc.Close()

	if total != 116 {
		t.Errorf("total = %d, want 116", total)
	}
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != body {
		t.Errorf("body = %q, want %q", got, body)
	}
}

// TestGCSMissingObjectRemainsRecognizable covers "Missing GCS object":
// a deletion failure because the object does not exist must still let
// IsNotFound recognize the wrapped error, even after classification
// wraps it with a neutral marker.
func TestGCSMissingObjectRemainsRecognizable(t *testing.T) {
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `{"error":{"code":404,"message":"not found"}}`)
	}
	srv := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(srv.Close)
	client := newTestGCSClient(t, srv.URL, nil)
	repo := NewGCSObjectRepository(client, "test-bucket")

	err := repo.Delete(context.Background(), "missing-key")
	if err == nil {
		t.Fatal("expected an error deleting a missing object")
	}
	if !IsNotFound(err) {
		t.Errorf("IsNotFound(%v) = false, want true", err)
	}
	if !errors.Is(err, storage.ErrObjectNotExist) {
		t.Errorf("expected errors.Is(err, storage.ErrObjectNotExist), got %v", err)
	}
	if !errors.Is(err, ErrPermanent) {
		t.Errorf("expected a missing-object deletion to classify permanent, got %v", err)
	}
	var gErr *googleapi.Error
	if !errors.As(err, &gErr) {
		t.Errorf("expected errors.As to still reach the underlying *googleapi.Error, got %v", err)
	}
}

// TestGCSOpenReaderMissingObjectIsPermanent covers "GCS sentinel-only
// missing resource" for OpenReader: a real SDK XML 404 response (a bare
// body with no JSON error payload, so the SDK returns the bare
// storage.ErrObjectNotExist sentinel with no *googleapi.Error at all)
// must still classify permanent.
func TestGCSOpenReaderMissingObjectIsPermanent(t *testing.T) {
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}
	srv := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(srv.Close)
	client := newTestGCSClient(t, srv.URL, nil)
	repo := NewGCSObjectRepository(client, "test-bucket")

	_, _, err := repo.OpenReader(context.Background(), "missing-key", 0, 10)
	if err == nil {
		t.Fatal("expected an error opening a missing object")
	}
	if !errors.Is(err, ErrPermanent) {
		t.Errorf("expected a bare XML 404 to classify permanent, got %v", err)
	}
	if !errors.Is(err, storage.ErrObjectNotExist) {
		t.Errorf("expected errors.Is(err, storage.ErrObjectNotExist), got %v", err)
	}
}
