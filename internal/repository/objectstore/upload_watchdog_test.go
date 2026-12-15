package objectstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"google.golang.org/api/option"
)

// withShortInactivityTimeout overrides uploadBodyInactivityTimeout for
// the duration of a test, restoring it on cleanup - tests must shorten
// this instead of waiting out the real 60 seconds.
func withShortInactivityTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	orig := uploadBodyInactivityTimeout
	uploadBodyInactivityTimeout = d
	t.Cleanup(func() { uploadBodyInactivityTimeout = orig })
}

// newTestGCSClient builds a *storage.Client whose requests all go to a
// local httptest server, bypassing real Google credential discovery,
// with the same shared upload-watchdog transport production code uses.
func newTestGCSClient(t *testing.T, endpoint string) *storage.Client {
	t.Helper()
	client, err := storage.NewClient(context.Background(),
		option.WithEndpoint(endpoint),
		option.WithoutAuthentication(),
		option.WithHTTPClient(&http.Client{Transport: NewUploadGuardedTransport()}),
	)
	if err != nil {
		t.Fatalf("storage.NewClient: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// blockingHandler never reads its request body and never responds
// until block is closed, standing in for a peer that stops consuming
// (or stops responding to) an upload.
func blockingHandler(block <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		<-block
	}
}

// TestUploadBodyStallCancelsBothProviderUploads covers "Peer stops
// consuming the body": a server that accepts a connection but never
// reads the body - whether that stops the transport immediately via
// backpressure once its buffering is exhausted, or only once the body
// has been fully read and the peer still never responds - must make
// both the S3 and GCS upload paths cancel within the inactivity bound
// and return a stall error. Single-part payloads keep this fast and
// deterministic instead of depending on the host's actual socket
// buffer size; TestUploadBodyEOFStillBoundsCommitWait below exercises
// the EOF-already-reached half explicitly.
func TestUploadBodyStallCancelsBothProviderUploads(t *testing.T) {
	withShortInactivityTimeout(t, 150*time.Millisecond)

	t.Run("S3", func(t *testing.T) {
		// block is closed before this subtest function returns (not via
		// t.Cleanup), so the handler goroutine has already unblocked by
		// the time newTestS3Client's own t.Cleanup(srv.Close) runs -
		// otherwise Close would wait forever for a handler that is
		// itself waiting for this same channel.
		block := make(chan struct{})
		defer close(block)
		client, _ := newTestS3Client(t, http.HandlerFunc(blockingHandler(block)))
		repo := NewS3ObjectRepository(client, "test-bucket")

		start := time.Now()
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(1024*1024)))
		elapsed := time.Since(start)

		if err == nil {
			t.Fatal("expected a stall error")
		}
		if !errors.Is(err, zerrors.ErrUploadBodyStalled) {
			t.Errorf("err = %v, want it to wrap ErrUploadBodyStalled", err)
		}
		if elapsed > 10*time.Second {
			t.Errorf("Upload took %s, want close to the inactivity bound", elapsed)
		}
	})

	t.Run("GCS", func(t *testing.T) {
		block := make(chan struct{})
		srv := httptest.NewServer(blockingHandler(block))
		// Deferred in this order so close(block) (unblocking the
		// handler) runs before srv.Close() (which waits for it) - defer
		// runs LIFO, so the later defer (close(block)) fires first.
		defer srv.Close()
		defer close(block)
		client := newTestGCSClient(t, srv.URL)
		repo := NewGCSObjectRepository(client, "test-bucket")

		start := time.Now()
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(1024*1024)))
		elapsed := time.Since(start)

		if err == nil {
			t.Fatal("expected a stall error")
		}
		if !errors.Is(err, zerrors.ErrUploadBodyStalled) {
			t.Errorf("err = %v, want it to wrap ErrUploadBodyStalled", err)
		}
		if elapsed > 10*time.Second {
			t.Errorf("Upload took %s, want close to the inactivity bound", elapsed)
		}
	})
}

// slowDripReader returns its bytes in small chunks separated by delay,
// for a total of size bytes - a source whose transport reads keep
// returning positive progress well inside the inactivity bound, but
// whose overall transfer takes longer than that bound.
type slowDripReader struct {
	remaining int
	chunk     int
	delay     time.Duration
}

func (r *slowDripReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	time.Sleep(r.delay)
	n := r.chunk
	if n > len(p) {
		n = len(p)
	}
	if n > r.remaining {
		n = r.remaining
	}
	for i := 0; i < n; i++ {
		p[i] = 0
	}
	r.remaining -= n
	return n, nil
}

// TestUploadBodyProgressRenewsInactivityBudget covers "Slow progress
// continues beyond one interval": as long as request-body reads keep
// returning positive bytes at intervals shorter than the inactivity
// bound, the upload must succeed even though the whole transfer runs
// much longer than that bound - including when the source supplies
// its bytes across many separate reads rather than one.
func TestUploadBodyProgressRenewsInactivityBudget(t *testing.T) {
	withShortInactivityTimeout(t, 100*time.Millisecond)

	var uploadCalls int
	handler := func(w http.ResponseWriter, r *http.Request) {
		uploadCalls++
		io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	repo := NewS3ObjectRepository(client, "test-bucket")

	// 20 chunks of 64 KiB every 30ms: ~600ms total, far beyond the
	// 100ms inactivity bound, but each gap is well inside it.
	src := &slowDripReader{remaining: 20 * 64 * 1024, chunk: 64 * 1024, delay: 30 * time.Millisecond}

	start := time.Now()
	_, err := repo.Upload(context.Background(), "test-key", src)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if elapsed < 500*time.Millisecond {
		t.Errorf("Upload finished in %s; test setup bug: expected the drip to take noticeably longer than one inactivity window", elapsed)
	}
}

// TestUploadBodyEOFStillBoundsCommitWait covers "Last body bytes do
// not disable the guard": once the transport reaches body EOF but the
// server withholds response headers, the upload must still fail
// within the inactivity bound measured from the last positive body
// read - not hang forever because EOF supposedly disarmed the guard.
func TestUploadBodyEOFStillBoundsCommitWait(t *testing.T) {
	withShortInactivityTimeout(t, 150*time.Millisecond)

	block := make(chan struct{})
	handler := func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body) // fully drains the body: a real EOF
		<-block                     // then withholds the response indefinitely
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	// Registered after newTestS3Client's own t.Cleanup(srv.Close), so -
	// Cleanup runs LIFO - this closes block and unblocks the handler
	// before Close waits for it.
	t.Cleanup(func() { close(block) })
	repo := NewS3ObjectRepository(client, "test-bucket")

	start := time.Now()
	_, err := repo.Upload(context.Background(), "test-key", strings.NewReader("a small request body"))
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected a stall error")
	}
	if !errors.Is(err, zerrors.ErrUploadBodyStalled) {
		t.Errorf("err = %v, want it to wrap ErrUploadBodyStalled", err)
	}
	if elapsed < uploadBodyInactivityTimeout {
		t.Errorf("Upload returned after %s, before its own %s inactivity bound had even elapsed", elapsed, uploadBodyInactivityTimeout)
	}
	if elapsed > 10*time.Second {
		t.Errorf("Upload took %s, want close to the inactivity bound", elapsed)
	}
}
