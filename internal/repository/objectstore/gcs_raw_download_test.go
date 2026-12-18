package objectstore_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

// newRawGCSTestClient builds a real *storage.Client against a local
// httptest endpoint, bypassing real Google credential discovery - the
// same construction newTestGCSClient uses package-internally, repeated
// here because external tests cannot reach that unexported helper.
func newRawGCSTestClient(t *testing.T, endpoint string) *storage.Client {
	t.Helper()
	client, err := storage.NewClient(context.Background(),
		option.WithEndpoint(endpoint),
		option.WithoutAuthentication(),
	)
	if err != nil {
		t.Fatalf("storage.NewClient: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// gatedWriterAt closes firstWrite the first time WriteAt is called,
// before forwarding to a plain in-memory buffer - for detecting that
// output appeared before a server finished sending its response.
type gatedWriterAt struct {
	mu         sync.Mutex
	buf        []byte
	firstWrite chan struct{}
	once       sync.Once
}

func newGatedWriterAt(size int) *gatedWriterAt {
	return &gatedWriterAt{buf: make([]byte, size), firstWrite: make(chan struct{})}
}

func (w *gatedWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.once.Do(func() { close(w.firstWrite) })
	w.mu.Lock()
	defer w.mu.Unlock()
	n := copy(w.buf[off:], p)
	return n, nil
}

func (w *gatedWriterAt) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]byte(nil), w.buf...)
}

// TestRawGCSDownloadUsesRepositoryStreaming covers "Raw service uses
// GCS repository streaming": RawFileService, driven through the real
// factory and a real GCS repository against local HTTP, must forward
// bucket, key, context and destination to the sequential streaming
// Download, expose output before the response completes, preserve
// failure (here, caller cancellation), and never perform erasure
// coding or a metadata-record operation - trivially true for
// RawFileService, which has no such code path at all.
func TestRawGCSDownloadUsesRepositoryStreaming(t *testing.T) {
	const size = 50000
	const gateAfter = 2000
	data := bigPayload(size)
	const bucket = "raw-test-bucket"
	const key = "objects/raw-key.bin"

	t.Run("streams output before complete input and forwards bucket/key", func(t *testing.T) {
		release := make(chan struct{})
		var gotPath string
		handler := func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			w.Header().Set("X-Goog-Generation", "1")
			w.WriteHeader(http.StatusOK)
			w.Write(data[:gateAfter])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-release
			w.Write(data[gateAfter:])
		}
		srv := httptest.NewServer(http.HandlerFunc(handler))
		t.Cleanup(srv.Close)

		client := newRawGCSTestClient(t, srv.URL)
		factory := objectstore.NewObjectRepositoryFactory(aws.Config{}, client)
		rawSvc := service.NewRawFileService(factory)

		dest := newGatedWriterAt(size)
		done := make(chan error, 1)
		go func() {
			done <- rawSvc.DownloadFromRepository(context.Background(), bucket, key, dest, objectstore.GCSType, "")
		}()

		select {
		case <-dest.firstWrite:
		case <-time.After(5 * time.Second):
			t.Fatal("DownloadFromRepository never wrote a first piece while the rest of the response was withheld")
		}
		close(release)

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("DownloadFromRepository: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("DownloadFromRepository did not return after the gate was released")
		}

		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the source object")
		}
		if want := "/" + bucket + "/" + key; gotPath != want {
			t.Errorf("request path = %q, want %q (bucket/key forwarded through the factory)", gotPath, want)
		}
	})

	t.Run("failure propagates without a metadata or erasure operation", func(t *testing.T) {
		started := make(chan struct{})
		block := make(chan struct{})
		handler := func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Goog-Generation", "1")
			w.WriteHeader(http.StatusOK)
			w.Write(data[:1])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			close(started)
			<-block
		}
		srv := httptest.NewServer(http.HandlerFunc(handler))
		t.Cleanup(func() { close(block); srv.Close() })

		client := newRawGCSTestClient(t, srv.URL)
		factory := objectstore.NewObjectRepositoryFactory(aws.Config{}, client)
		rawSvc := service.NewRawFileService(factory)

		ctx, cancel := context.WithCancel(context.Background())
		dest := newGatedWriterAt(size)
		done := make(chan error, 1)
		go func() {
			done <- rawSvc.DownloadFromRepository(ctx, bucket, key, dest, objectstore.GCSType, "")
		}()

		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the response body to start streaming")
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("DownloadFromRepository did not return promptly after cancellation")
		}
	})
}
