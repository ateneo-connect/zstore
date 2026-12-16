package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// rangeRequest records one GetObject request this fake received.
type rangeRequest struct {
	rangeHeader string
}

// downloadFake serves ranged GetObject requests for a fixed in-memory
// object, for exercising transfermanager's ranges-mode download
// against a local server.
type downloadFake struct {
	t    *testing.T
	data []byte

	mu       sync.Mutex
	requests []rangeRequest

	// gate, if non-nil, observes (and can force) the peak number of
	// simultaneously in-flight requests - see concurrencyGate. The
	// very first request is never gated: ranges-mode download issues
	// it alone, synchronously, before the worker pool for the
	// remaining ranges even starts, so gating it too would deadlock
	// waiting for workers that cannot start yet.
	gate *concurrencyGate

	// failBodyUntilAttempt, if set, makes every request for
	// failRange truncate its body (causing a client-side body read
	// error) until that range's request count reaches this value -
	// the next (and all subsequent) requests for it succeed.
	failRange            string
	failBodyUntilAttempt int
	rangeAttempts        map[string]int

	// emptyObject, if true, makes every ranged GET respond 416 (S3's
	// behavior for any byte-range request against a zero-byte
	// object), regardless of data.
	emptyObject bool
}

func newDownloadFake(t *testing.T, data []byte) *downloadFake {
	return &downloadFake{t: t, data: data, rangeAttempts: map[string]int{}}
}

func (f *downloadFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rng := r.Header.Get("Range")
	f.mu.Lock()
	f.requests = append(f.requests, rangeRequest{rangeHeader: rng})
	requestNum := len(f.requests)
	f.mu.Unlock()

	if f.gate != nil && requestNum > 1 {
		f.gate.enter()
		defer f.gate.leave()
	}

	if f.emptyObject {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable</Message></Error>`)
		return
	}

	start, end, ok := parseRangeHeader(rng, int64(len(f.data)))
	if !ok {
		f.t.Fatalf("downloadFake: unparseable Range header %q", rng)
	}
	body := f.data[start : end+1]

	f.mu.Lock()
	f.rangeAttempts[rng]++
	attempt := f.rangeAttempts[rng]
	fail := f.failRange != "" && rng == f.failRange && attempt <= f.failBodyUntilAttempt
	f.mu.Unlock()

	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(f.data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusPartialContent)
	if fail {
		// Write only half the declared body, then return: net/http
		// detects the short write against the declared Content-Length
		// and closes the connection, giving the client an
		// unexpected-EOF body read error - a truncated response, not
		// a clean one.
		w.Write(body[:len(body)/2])
		return
	}
	w.Write(body)
}

func parseRangeHeader(rng string, total int64) (start, end int64, ok bool) {
	rng = strings.TrimPrefix(rng, "bytes=")
	parts := strings.SplitN(rng, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	start, err1 := strconv.ParseInt(parts[0], 10, 64)
	end, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	if end >= total {
		end = total - 1
	}
	return start, end, true
}

func newDownloadTestClient(t *testing.T, handler http.Handler) *S3ObjectRepository {
	t.Helper()
	client, _ := newTestS3Client(t, handler)
	repo := NewS3ObjectRepository(client, "test-bucket")
	return &repo
}

// inMemoryWriterAt is a simple io.WriterAt over a fixed-size buffer, for
// checking exact downloaded bytes.
type inMemoryWriterAt struct {
	mu   sync.Mutex
	buf  []byte
	logs []time.Time
}

func newInMemoryWriterAt(size int64) *inMemoryWriterAt {
	return &inMemoryWriterAt{buf: make([]byte, size)}
}

func (w *inMemoryWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.logs = append(w.logs, time.Now())
	n := copy(w.buf[off:], p)
	return n, nil
}

func (w *inMemoryWriterAt) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]byte(nil), w.buf...)
}

// TestS3TransferDownloadUsesExplicitRanges covers "Raw download ranges
// and concurrency": requests must use inclusive 5 MiB ranges with up
// to five concurrent data requests - observed as the true peak number
// of simultaneously in-flight range requests reaching 5 and never
// exceeding it, not inferred from a fixture too small to need more
// than a few workers - and the destination must receive the exact
// object bytes.
func TestS3TransferDownloadUsesExplicitRanges(t *testing.T) {
	const size = 6*downloadPartSize + 1024*1024 // 7 ranges: six 5MiB ranges, one 1MiB remainder (~31 MiB)
	data := bigPayload(size)
	fake := newDownloadFake(t, data)
	fake.gate = newConcurrencyGate(downloadConcurrency)
	repo := newDownloadTestClient(t, fake)

	dest := newInMemoryWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.requests) != 7 {
		t.Fatalf("got %d range requests, want 7", len(fake.requests))
	}
	wantRanges := map[string]bool{
		"bytes=0-5242879":         false,
		"bytes=5242880-10485759":  false,
		"bytes=10485760-15728639": false,
		"bytes=15728640-20971519": false,
		"bytes=20971520-26214399": false,
		"bytes=26214400-31457279": false,
		"bytes=31457280-32505855": false,
	}
	for _, req := range fake.requests {
		if _, ok := wantRanges[req.rangeHeader]; !ok {
			t.Errorf("unexpected range %q", req.rangeHeader)
			continue
		}
		wantRanges[req.rangeHeader] = true
	}
	for rng, seen := range wantRanges {
		if !seen {
			t.Errorf("never saw expected range %q among %v", rng, fake.requests)
		}
	}
	if peak := fake.gate.peakInFlight(); peak != downloadConcurrency {
		t.Errorf("peak simultaneously in-flight range requests = %d, want exactly %d", peak, downloadConcurrency)
	}
}

// TestS3TransferDownloadPreservesBodyAttemptBudget covers "Fourth body
// attempt succeeds": the same range's body may fail on three attempts
// and still succeed on the fourth, with exact output bytes and no
// fifth attempt.
func TestS3TransferDownloadPreservesBodyAttemptBudget(t *testing.T) {
	const size = 1000
	data := bigPayload(size)
	fake := newDownloadFake(t, data)
	fake.failRange = fmt.Sprintf("bytes=0-%d", downloadPartSize-1) // single-chunk request: whole object, requested range exceeds object size
	fake.failBodyUntilAttempt = 3
	repo := newDownloadTestClient(t, fake)

	dest := newInMemoryWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	attempts := fake.rangeAttempts[fake.failRange]
	if attempts != 4 {
		t.Errorf("body was attempted %d times, want exactly 4 (3 failures + 1 success)", attempts)
	}
}

// TestS3TransferDownloadBodyRetriesExhausted covers "Body retry
// exhaustion": once all four body attempts fail, the download must
// return an error and never report successful completion.
func TestS3TransferDownloadBodyRetriesExhausted(t *testing.T) {
	const size = 1000
	data := bigPayload(size)
	fake := newDownloadFake(t, data)
	fake.failRange = fmt.Sprintf("bytes=0-%d", downloadPartSize-1)
	fake.failBodyUntilAttempt = downloadBodyMaxRetries + 5 // always fail
	repo := newDownloadTestClient(t, fake)

	dest := newInMemoryWriterAt(size)
	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected an error after exhausting every body attempt")
	}

	fake.mu.Lock()
	attempts := fake.rangeAttempts[fake.failRange]
	fake.mu.Unlock()
	if attempts != downloadBodyMaxRetries {
		t.Errorf("body was attempted %d times, want exactly %d", attempts, downloadBodyMaxRetries)
	}
}

// TestS3TransferDownloadCancellationPreservesCause covers "Cancellation
// during a response body": canceling the caller's context while a raw
// S3 response body is being consumed must terminate transfer work and
// return an error matching the caller's own context error.
func TestS3TransferDownloadCancellationPreservesCause(t *testing.T) {
	const size = 1000
	data := bigPayload(size)
	started := make(chan struct{})
	block := make(chan struct{})
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", size-1, size))
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(data[:1])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(started)
		<-block
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	repo := NewS3ObjectRepository(client, "test-bucket")
	t.Cleanup(func() { close(block) })

	ctx, cancel := context.WithCancel(context.Background())
	dest := newInMemoryWriterAt(size)
	errCh := make(chan error, 1)
	go func() {
		errCh <- repo.Download(ctx, "test-key", dest)
	}()

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the response body to start streaming")
	}
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected an error after cancellation")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Download did not return promptly after cancellation")
	}
}

// TestS3TransferDownloadCancellationJoinsHiddenBodyReadCause covers
// "Cancellation hidden inside a body-read error": transfermanager's
// own errReadingBody (api_op_GetObject.go) has no Unwrap - confirmed
// by reading the pinned SDK source, not assumed - so when the
// caller's context is canceled while an *active* response body is
// being read, the error chunk.ReadFrom returns, however it reflects
// that cancellation, is discarded: tryDownloadChunk always rewraps it
// as a bare &errReadingBody{err: err} (api_op_DownloadObject.go), and
// errors.Is can never reach inside that type's unexported field.
//
// This differs from TestS3TransferDownloadCancellationPreservesCause:
// there, cancellation happens to produce a *second* GetObject call
// that fails fast (context already done) with a directly-visible
// error, which overrides the first, hidden one - so that test's
// fixture cannot by itself prove the join is needed (see design's
// SC3 note). Here, every earlier attempt fails on a plain truncated
// body (unrelated to cancellation, retried normally), and only the
// final allowed attempt - after which transfermanager's retry loop
// has nothing left to try - is canceled mid-body, so its hidden
// error is unavoidably the one the whole Download call returns.
func TestS3TransferDownloadCancellationJoinsHiddenBodyReadCause(t *testing.T) {
	const size = 1000
	data := bigPayload(size)

	var attempts int32
	startedFinal := make(chan struct{})
	block := make(chan struct{})
	handler := func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", size-1, size))
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.WriteHeader(http.StatusPartialContent)
		if n < downloadBodyMaxRetries {
			// An ordinary truncated body: short write against the
			// declared Content-Length, then the handler returns and
			// net/http closes the connection - an unexpected-EOF body
			// read failure with nothing to do with cancellation,
			// retried the same way TestS3TransferDownloadPreservesBodyAttemptBudget's
			// fixture is.
			w.Write(data[:size/2])
			return
		}
		// The final allowed attempt: start streaming, then stall so
		// the test can cancel while this body read is active.
		w.Write(data[:1])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(startedFinal)
		<-block
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	repo := NewS3ObjectRepository(client, "test-bucket")
	t.Cleanup(func() { close(block) })

	ctx, cancel := context.WithCancel(context.Background())
	dest := newInMemoryWriterAt(size)
	errCh := make(chan error, 1)
	go func() {
		errCh <- repo.Download(ctx, "test-key", dest)
	}()

	select {
	case <-startedFinal:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the final attempt's body to start streaming")
	}
	// The server has flushed headers and the first body byte to the
	// socket, but the client's GetObject call itself only returns
	// once it has finished parsing the response on its own side; a
	// cancel racing that still-in-flight call (rather than the
	// already-returned body read afterward) surfaces as a clean,
	// directly-visible operation cancellation instead of the hidden
	// body-read error this test exists to exercise. Give the client a
	// moment to actually return from GetObject and be blocked inside
	// chunk.ReadFrom first.
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected an error after cancellation")
		}
		if !strings.Contains(err.Error(), "failed to read part body") {
			t.Errorf("expected transfermanager's body-read wrapping in the error, got: %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Download did not return promptly after cancellation")
	}
	if got := atomic.LoadInt32(&attempts); got != downloadBodyMaxRetries {
		t.Errorf("body was attempted %d times, want exactly %d (every attempt exhausted)", got, downloadBodyMaxRetries)
	}
}

// blockingWriterAt wraps an io.WriterAt, blocking the Nth WriteAt call
// (1-indexed) until release is closed, and failing with failErr on any
// call at or after failAt - for exercising pending-write and
// stop-before-return semantics.
type blockingWriterAt struct {
	inner   *inMemoryWriterAt
	blockAt int32
	release chan struct{}

	failAt  int32
	failErr error

	calls int32
}

func (w *blockingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	n := atomic.AddInt32(&w.calls, 1)
	if w.failAt != 0 && n >= w.failAt {
		return 0, w.failErr
	}
	if w.blockAt != 0 && n == w.blockAt {
		<-w.release
	}
	return w.inner.WriteAt(p, off)
}

// TestS3TransferDownloadWaitsForDestinationWrites covers "Pending
// writes delay success": if S3 has supplied all bytes but the
// destination still has a blocked write, download success must wait
// for that write before returning.
func TestS3TransferDownloadWaitsForDestinationWrites(t *testing.T) {
	const size = 1000
	data := bigPayload(size)
	fake := newDownloadFake(t, data)
	repo := newDownloadTestClient(t, fake)

	dest := &blockingWriterAt{inner: newInMemoryWriterAt(size), blockAt: 1, release: make(chan struct{})}

	done := make(chan error, 1)
	go func() {
		done <- repo.Download(context.Background(), "test-key", dest)
	}()

	select {
	case <-done:
		t.Fatal("Download returned before its blocked write was released")
	case <-time.After(200 * time.Millisecond):
	}

	close(dest.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Download: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Download did not return after the blocked write was released")
	}
	if !bytes.Equal(dest.inner.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
}

// TestS3TransferDownloadStopsBeforeReturn covers "Failure leaves no
// late writes": a destination write failure must report failure, join
// every worker before returning, and perform no writes after it
// returns.
func TestS3TransferDownloadStopsBeforeReturn(t *testing.T) {
	const size = 4 * downloadPartSize // several ranges, concurrency in play
	data := bigPayload(size)
	fake := newDownloadFake(t, data)
	repo := newDownloadTestClient(t, fake)

	dest := &blockingWriterAt{inner: newInMemoryWriterAt(size), failAt: 1, failErr: errors.New("simulated destination failure")}

	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected a destination write failure")
	}
	callsAtReturn := atomic.LoadInt32(&dest.calls)

	// Stop() has already joined every write worker by the time
	// Download returned, so no further WriteAt call can land - check
	// deterministically, not by racing a timer.
	time.Sleep(50 * time.Millisecond)
	if got := atomic.LoadInt32(&dest.calls); got != callsAtReturn {
		t.Errorf("WriteAt was called %d more time(s) after Download returned", got-callsAtReturn)
	}
}

// TestS3TransferDownloadEmptyObject covers "Empty raw object":
// downloading an existing zero-byte object must succeed with zero
// destination bytes, leaving the caller owning the destination.
func TestS3TransferDownloadEmptyObject(t *testing.T) {
	fake := newDownloadFake(t, nil)
	fake.emptyObject = true
	repo := newDownloadTestClient(t, fake)

	dest := newInMemoryWriterAt(0)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download of an empty object: %v", err)
	}
	if len(dest.Bytes()) != 0 {
		t.Errorf("destination has %d bytes, want 0", len(dest.Bytes()))
	}
}

var _ io.WriterAt = (*blockingWriterAt)(nil)
