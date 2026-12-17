package objectstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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
// routed through rt (nil means the same shared upload-watchdog
// transport production code uses).
func newTestGCSClient(t *testing.T, endpoint string, rt http.RoundTripper) *storage.Client {
	t.Helper()
	if rt == nil {
		rt = NewUploadGuardedTransport()
	}
	client, err := storage.NewClient(context.Background(),
		option.WithEndpoint(endpoint),
		option.WithoutAuthentication(),
		option.WithHTTPClient(&http.Client{Transport: rt}),
	)
	if err != nil {
		t.Fatalf("storage.NewClient: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// countingRT wraps req.Body with a counter before the watchdog's own
// transport ever sees it, so the count reflects bytes the HTTP
// transport itself actually read from the source - not bytes an SDK
// may have buffered without the transport ever reading them.
type countingRT struct {
	inner http.RoundTripper
	n     *int64
}

func (c countingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		req.Body = &countingBody{ReadCloser: req.Body, n: c.n}
	}
	return c.inner.RoundTrip(req)
}

type countingBody struct {
	io.ReadCloser
	n *int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	atomic.AddInt64(b.n, int64(n))
	return n, err
}

// blockingHandler counts every request it receives (for "no additional
// SDK retry cycle" assertions) and never reads a request's body or
// responds to it until block is closed - standing in for a peer that
// stops consuming (or stops responding to) an upload.
func blockingHandler(reqs *int32, block <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(reqs, 1)
		<-block
	}
}

// TestUploadBodyStallCancelsBothProviderUploads covers "Peer stops
// consuming the body": a server that accepts a connection but never
// reads the body must make both the S3 and GCS upload paths cancel
// within the inactivity bound and return a stall error, without an
// additional request reaching the server afterward. bodySize exceeds
// uploadPartSize (one single PutObject or GCS write, no multipart)
// while still leaving this host's loopback socket buffering unable to
// absorb it in full before the stall fires - confirmed by asserting
// the transport consumed less than the whole body - so the stall is
// driven by genuine backpressure, not a body that already reached EOF
// fully buffered. TestUploadBodyEOFStillBoundsCommitWait below
// exercises the EOF-already-reached half explicitly.
func TestUploadBodyStallCancelsBothProviderUploads(t *testing.T) {
	withShortInactivityTimeout(t, 150*time.Millisecond)
	const bodySize = 4*1024*1024 + 1

	t.Run("S3", func(t *testing.T) {
		// Deferred in this order so close(block) (unblocking the
		// handler) runs before srv.Close() (which waits for it) - defer
		// runs LIFO, so the later defer (close(block)) fires first.
		var reqs int32
		block := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(blockingHandler(&reqs, block)))
		defer srv.Close()
		defer close(block)

		var consumed int64
		client := s3.NewFromConfig(aws.Config{
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			HTTPClient:  &http.Client{Transport: countingRT{inner: NewUploadGuardedTransport(), n: &consumed}},
		}, func(o *s3.Options) { o.BaseEndpoint = aws.String(srv.URL); o.UsePathStyle = true })
		repo := NewS3ObjectRepository(client, "test-bucket")

		start := time.Now()
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(bodySize)), UploadOptions{})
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
		if got := atomic.LoadInt64(&consumed); got >= bodySize {
			t.Errorf("transport consumed %d of %d body bytes, want less: the stall must come from backpressure, not a body the OS already buffered in full", got, int64(bodySize))
		}
		if got := atomic.LoadInt32(&reqs); got != 1 {
			t.Errorf("server received %d requests, want exactly 1 (no additional SDK retry cycle after the stall)", got)
		}
	})

	t.Run("GCS", func(t *testing.T) {
		var reqs int32
		block := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(blockingHandler(&reqs, block)))
		// Deferred in this order so close(block) (unblocking the
		// handler) runs before srv.Close() (which waits for it) - defer
		// runs LIFO, so the later defer (close(block)) fires first.
		defer srv.Close()
		defer close(block)

		var consumed int64
		client := newTestGCSClient(t, srv.URL, countingRT{inner: NewUploadGuardedTransport(), n: &consumed})
		repo := NewGCSObjectRepository(client, "test-bucket")

		start := time.Now()
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(bodySize)), UploadOptions{})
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
		if got := atomic.LoadInt64(&consumed); got >= bodySize {
			t.Errorf("transport consumed %d of %d body bytes, want less: the stall must come from backpressure, not a body the OS already buffered in full", got, int64(bodySize))
		}
		if got := atomic.LoadInt32(&reqs); got != 1 {
			t.Errorf("server received %d requests, want exactly 1", got)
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
//
// This drives the drip through NewUploadGuardedTransport directly
// instead of through an S3 repository Upload call: transfermanager
// reads a whole part into its own buffer (its default part size)
// before issuing any HTTP request, so a drip small enough to fit in
// one part would already be fully buffered before the transport's
// own reads ever saw it - never exercising the per-read timer reset
// this scenario is actually about.
func TestUploadBodyProgressRenewsInactivityBudget(t *testing.T) {
	withShortInactivityTimeout(t, 100*time.Millisecond)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := newUploadWatchdogContext(context.Background())
	defer cancel(nil)

	// 20 chunks of 1 KiB every 30ms: ~600ms total, far beyond the
	// 100ms inactivity bound, but each gap is well inside it.
	src := &slowDripReader{remaining: 20 * 1024, chunk: 1024, delay: 30 * time.Millisecond}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, srv.URL+"/b/k", io.NopCloser(src))
	if err != nil {
		t.Fatalf("NewRequestWithContext: %v", err)
	}
	req.ContentLength = 20 * 1024

	start := time.Now()
	resp, err := (&http.Client{Transport: NewUploadGuardedTransport()}).Do(req)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("slow but progressing request failed after %s: %v", elapsed, err)
	}
	resp.Body.Close()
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
	_, err := repo.Upload(context.Background(), "test-key", strings.NewReader("a small request body"), UploadOptions{})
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
