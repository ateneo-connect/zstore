package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// streamRequest records one GetObject request a streamDownloadFake
// received: its Range and If-Match headers, each "" if absent.
type streamRequest struct {
	rangeHeader, ifMatch string
}

// streamDownloadFake serves GetObject requests through respond, a
// per-test callback given the 1-indexed request number, for exercising
// S3ObjectRepository.Download's one-request-at-a-time streaming and
// resume behavior against a local server.
type streamDownloadFake struct {
	t *testing.T

	mu                     sync.Mutex
	requests               []streamRequest
	inFlight, peakInFlight int

	respond func(n int, w http.ResponseWriter, r *http.Request)
}

func (f *streamDownloadFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, streamRequest{rangeHeader: r.Header.Get("Range"), ifMatch: r.Header.Get("If-Match")})
	n := len(f.requests)
	f.inFlight++
	if f.inFlight > f.peakInFlight {
		f.peakInFlight = f.inFlight
	}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()
	f.respond(n, w, r)
}

func (f *streamDownloadFake) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

func (f *streamDownloadFake) requestAt(n int) streamRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[n-1]
}

func (f *streamDownloadFake) peak() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peakInFlight
}

// newStreamDownloadTestClient builds an *S3ObjectRepository whose
// requests all go to a local httptest server running handler.
func newStreamDownloadTestClient(t *testing.T, handler http.Handler) *S3ObjectRepository {
	t.Helper()
	client, _ := newTestS3Client(t, handler)
	repo := NewS3ObjectRepository(client, "test-bucket")
	return &repo
}

// writeInitialResponse writes a 200 response declaring the whole
// object's length (etag omitted if ""), then only deliver bytes of
// data - net/http detects any shortfall against the declared
// Content-Length and aborts the connection, giving the client an
// unexpected-EOF body read error.
func writeInitialResponse(w http.ResponseWriter, data []byte, etag string, deliver int) {
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.WriteHeader(http.StatusOK)
	w.Write(data[:deliver])
}

// writeResumedResponse writes a 206 response for data[offset:],
// reporting total via Content-Range, delivering only deliver bytes of
// it (the rest, if deliver < 0).
func writeResumedResponse(w http.ResponseWriter, data []byte, offset, total int64, deliver int) {
	body := data[offset:]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, total-1, total))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusPartialContent)
	if deliver < 0 || deliver > len(body) {
		deliver = len(body)
	}
	w.Write(body[:deliver])
}

// writeRecord is one WriteAt call a recordingWriterAt observed.
type writeRecord struct {
	off int64
	n   int
}

// recordingWriterAt is an io.WriterAt over a fixed-size buffer that
// also records every call's offset and length, for checking exact
// downloaded bytes and the shape of the writes that produced them.
type recordingWriterAt struct {
	mu    sync.Mutex
	buf   []byte
	calls []writeRecord
}

func newRecordingWriterAt(size int64) *recordingWriterAt {
	return &recordingWriterAt{buf: make([]byte, size)}
}

func (w *recordingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, writeRecord{off: off, n: len(p)})
	n := copy(w.buf[off:], p)
	return n, nil
}

func (w *recordingWriterAt) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]byte(nil), w.buf...)
}

func (w *recordingWriterAt) Writes() []writeRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]writeRecord(nil), w.calls...)
}

// blockingWriterAt wraps a recordingWriterAt, blocking the Nth
// WriteAt call (1-indexed) until release is closed, and failing with
// failErr on any call at or after failAt - for exercising
// pending-write and stop-before-return semantics. If entered is
// non-nil, it is closed exactly once, right before the blockAt call
// starts blocking, so a caller can wait for that moment instead of a
// sleep.
type blockingWriterAt struct {
	inner   *recordingWriterAt
	blockAt int32
	release chan struct{}
	entered chan struct{}

	failAt  int32
	failErr error

	calls     int32
	enterOnce sync.Once
}

func (w *blockingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	n := atomic.AddInt32(&w.calls, 1)
	if w.failAt != 0 && n >= w.failAt {
		return 0, w.failErr
	}
	if w.blockAt != 0 && n == w.blockAt {
		if w.entered != nil {
			w.enterOnce.Do(func() { close(w.entered) })
		}
		<-w.release
	}
	return w.inner.WriteAt(p, off)
}

// TestS3StreamDownloadUsesOneGetObject covers "Raw download ranges
// and concurrency": a download of a large object without faults must
// issue exactly one GetObject, with no Range or If-Match header, and
// a peak of one in-flight data request; the destination must receive
// the exact object bytes through writes at strictly increasing,
// contiguous offsets, none larger than downloadCopyBufferSize.
func TestS3StreamDownloadUsesOneGetObject(t *testing.T) {
	const size = 12*1024*1024 + 7 // > 12 MiB, not a multiple of the copy buffer
	data := bigPayload(size)
	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		if n != 1 {
			t.Fatalf("unexpected request %d", n)
		}
		if rng := r.Header.Get("Range"); rng != "" {
			t.Errorf("first request carried Range = %q, want none", rng)
		}
		if im := r.Header.Get("If-Match"); im != "" {
			t.Errorf("first request carried If-Match = %q, want none", im)
		}
		writeInitialResponse(w, data, `"etag-1"`, len(data))
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
	if got := fake.requestCount(); got != 1 {
		t.Errorf("got %d requests, want exactly 1", got)
	}
	if peak := fake.peak(); peak != 1 {
		t.Errorf("peak simultaneously in-flight data requests = %d, want exactly 1", peak)
	}

	// The spec fixes this bound at 32768 bytes, independent of
	// whatever downloadCopyBufferSize happens to be set to; also pin
	// the constant itself, so a future change to it cannot silently
	// raise the bound this scenario actually requires.
	const maxWrite = 32768
	if downloadCopyBufferSize != maxWrite {
		t.Errorf("downloadCopyBufferSize = %d, want %d", downloadCopyBufferSize, maxWrite)
	}
	var wantOffset int64
	for _, call := range dest.Writes() {
		if call.off != wantOffset {
			t.Errorf("write at offset %d, want %d (strictly increasing, contiguous)", call.off, wantOffset)
		}
		if call.n > maxWrite {
			t.Errorf("write of %d bytes exceeds %d", call.n, maxWrite)
		}
		wantOffset += int64(call.n)
	}
	if wantOffset != size {
		t.Errorf("writes covered %d bytes, want %d", wantOffset, size)
	}
}

// TestS3StreamDownloadMissingObjectIsPermanent covers "Missing raw
// object": a download of a nonexistent object must return an error
// matching ErrPermanent, make no resume request, and write no
// destination bytes.
func TestS3StreamDownloadMissingObjectIsPermanent(t *testing.T) {
	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		if n != 1 {
			t.Fatalf("unexpected request %d", n)
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(0)
	err := repo.Download(context.Background(), "missing-key", dest)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !errors.Is(err, ErrPermanent) {
		t.Errorf("err = %v, want errors.Is(err, ErrPermanent)", err)
	}
	if got := fake.requestCount(); got != 1 {
		t.Errorf("got %d requests, want exactly 1 (no resume request)", got)
	}
	if got := len(dest.Writes()); got != 0 {
		t.Errorf("destination received %d writes, want 0", got)
	}
}

// TestS3StreamDownloadResumesFromOffset covers "Fourth body attempt
// succeeds": the body may fail after delivering some bytes, the next
// two resumed bodies may fail before delivering any byte, and the
// fourth attempt still completes the download with exact output
// bytes, every resumed request carrying Range: bytes=N- and the
// original ETag in If-Match, and no fifth attempt.
func TestS3StreamDownloadResumesFromOffset(t *testing.T) {
	const size = 1000
	const splitAt = 400
	const etag = `"etag-1"`
	data := bigPayload(size)

	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			writeInitialResponse(w, data, etag, splitAt)
		case 2, 3:
			writeResumedResponse(w, data, splitAt, size, 0)
		case 4:
			writeResumedResponse(w, data, splitAt, size, -1)
		default:
			t.Fatalf("unexpected request %d", n)
		}
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
	if got := fake.requestCount(); got != 4 {
		t.Errorf("got %d requests, want exactly 4 (no fifth attempt)", got)
	}
	for _, i := range []int{2, 3, 4} {
		req := fake.requestAt(i)
		if want := fmt.Sprintf("bytes=%d-", splitAt); req.rangeHeader != want {
			t.Errorf("request %d Range = %q, want %q", i, req.rangeHeader, want)
		}
		if req.ifMatch != etag {
			t.Errorf("request %d If-Match = %q, want %q", i, req.ifMatch, etag)
		}
	}
}

// TestS3StreamDownloadProgressResetsAttemptBudget covers "Progress
// resets the attempt budget": six consecutive attempts that each
// deliver at least one new byte before failing, followed by a
// seventh that completes the object, must succeed with exact output
// bytes, each resumed request starting at the first unwritten offset.
func TestS3StreamDownloadProgressResetsAttemptBudget(t *testing.T) {
	const chunk = 100
	const size = 7 * chunk
	const etag = `"etag-1"`
	data := bigPayload(size)

	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		if n > 7 {
			t.Fatalf("unexpected request %d", n)
		}
		offset := int64(n-1) * chunk
		if n == 1 {
			if n == 7 {
				writeInitialResponse(w, data, etag, len(data))
			} else {
				writeInitialResponse(w, data, etag, chunk)
			}
			return
		}
		if n == 7 {
			writeResumedResponse(w, data, offset, size, -1)
		} else {
			writeResumedResponse(w, data, offset, size, chunk)
		}
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
	if got := fake.requestCount(); got != 7 {
		t.Errorf("got %d requests, want exactly 7", got)
	}
	for i := 2; i <= 7; i++ {
		req := fake.requestAt(i)
		wantOffset := int64(i-1) * chunk
		if want := fmt.Sprintf("bytes=%d-", wantOffset); req.rangeHeader != want {
			t.Errorf("request %d Range = %q, want %q", i, req.rangeHeader, want)
		}
	}
}

// TestS3StreamDownloadBodyRetriesExhausted covers "Body retry
// exhaustion": once four consecutive attempts deliver no new bytes,
// the download must return an error, make no fifth attempt, and never
// report success.
func TestS3StreamDownloadBodyRetriesExhausted(t *testing.T) {
	const size = 1000
	const etag = `"etag-1"`
	data := bigPayload(size)

	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		if n > downloadBodyMaxAttempts {
			t.Fatalf("unexpected request %d", n)
		}
		if n == 1 {
			writeInitialResponse(w, data, etag, 0)
		} else {
			writeResumedResponse(w, data, 0, size, 0)
		}
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected an error after exhausting every body attempt")
	}
	if got := fake.requestCount(); got != downloadBodyMaxAttempts {
		t.Errorf("got %d requests, want exactly %d", got, downloadBodyMaxAttempts)
	}
}

// TestS3StreamDownloadShortBodyResumes covers "Short body is
// resumed": a response body that ends with EOF before Content-Length
// bytes have arrived must resume from the next unwritten offset and
// succeed with exact output bytes.
func TestS3StreamDownloadShortBodyResumes(t *testing.T) {
	const size = 1000
	const splitAt = 600
	const etag = `"etag-1"`
	data := bigPayload(size)

	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			writeInitialResponse(w, data, etag, splitAt)
		case 2:
			writeResumedResponse(w, data, splitAt, size, -1)
		default:
			t.Fatalf("unexpected request %d", n)
		}
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
	if got := fake.requestCount(); got != 2 {
		t.Errorf("got %d requests, want exactly 2", got)
	}
	req := fake.requestAt(2)
	if want := fmt.Sprintf("bytes=%d-", splitAt); req.rangeHeader != want {
		t.Errorf("resumed request Range = %q, want %q", req.rangeHeader, want)
	}
	if req.ifMatch != etag {
		t.Errorf("resumed request If-Match = %q, want %q", req.ifMatch, etag)
	}
}

// TestS3StreamDownloadObjectChangedFails covers "Object changed
// during download": a resumed request that receives
// 412 PreconditionFailed must return an error matching ErrPermanent
// and make no further request.
func TestS3StreamDownloadObjectChangedFails(t *testing.T) {
	const size = 1000
	const splitAt = 400
	const etag = `"etag-1"`
	data := bigPayload(size)

	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			writeInitialResponse(w, data, etag, splitAt)
		case 2:
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold.</Message></Error>`)
		default:
			t.Fatalf("unexpected request %d", n)
		}
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !errors.Is(err, ErrPermanent) {
		t.Errorf("err = %v, want errors.Is(err, ErrPermanent)", err)
	}
	if got := fake.requestCount(); got != 2 {
		t.Errorf("got %d requests, want exactly 2 (no further request)", got)
	}
}

// TestS3StreamDownloadRejectsInvalidResume covers "Invalid resumed
// response": a resumed response that is a full 200, or whose
// Content-Range start or total does not match, or whose first
// response had no ETag and its body fails, must return an error,
// write no bytes from that response, and make no further request.
func TestS3StreamDownloadRejectsInvalidResume(t *testing.T) {
	const size = 1000
	const splitAt = 400
	const etag = `"etag-1"`
	data := bigPayload(size)

	t.Run("full 200 response", func(t *testing.T) {
		fake := &streamDownloadFake{t: t}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
			switch n {
			case 1:
				writeInitialResponse(w, data, etag, splitAt)
			case 2:
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.WriteHeader(http.StatusOK)
				w.Write(data)
			default:
				t.Fatalf("unexpected request %d", n)
			}
		}
		repo := newStreamDownloadTestClient(t, fake)

		dest := newRecordingWriterAt(size)
		err := repo.Download(context.Background(), "test-key", dest)
		if err == nil {
			t.Fatal("expected an error")
		}
		if got := fake.requestCount(); got != 2 {
			t.Errorf("got %d requests, want exactly 2 (no further request)", got)
		}
		if got := dest.Bytes()[splitAt:]; !bytes.Equal(got, make([]byte, size-splitAt)) {
			t.Error("destination received bytes from the invalid resumed response")
		}
	})

	t.Run("mismatched Content-Range start", func(t *testing.T) {
		fake := &streamDownloadFake{t: t}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
			switch n {
			case 1:
				writeInitialResponse(w, data, etag, splitAt)
			case 2:
				// Reports the right total but the wrong start.
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", splitAt+1, size-1, size))
				w.Header().Set("Content-Length", strconv.Itoa(size-splitAt-1))
				w.WriteHeader(http.StatusPartialContent)
				w.Write(data[splitAt+1:])
			default:
				t.Fatalf("unexpected request %d", n)
			}
		}
		repo := newStreamDownloadTestClient(t, fake)

		dest := newRecordingWriterAt(size)
		err := repo.Download(context.Background(), "test-key", dest)
		if err == nil {
			t.Fatal("expected an error")
		}
		if got := fake.requestCount(); got != 2 {
			t.Errorf("got %d requests, want exactly 2 (no further request)", got)
		}
		if got := dest.Bytes()[splitAt:]; !bytes.Equal(got, make([]byte, size-splitAt)) {
			t.Error("destination received bytes from the invalid resumed response")
		}
	})

	t.Run("mismatched Content-Range total", func(t *testing.T) {
		fake := &streamDownloadFake{t: t}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
			switch n {
			case 1:
				writeInitialResponse(w, data, etag, splitAt)
			case 2:
				// Reports the right start but a different total, as if
				// the object had changed size between requests.
				const wrongTotal = 2 * size
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", splitAt, size-1, wrongTotal))
				w.Header().Set("Content-Length", strconv.Itoa(size-splitAt))
				w.WriteHeader(http.StatusPartialContent)
				w.Write(data[splitAt:])
			default:
				t.Fatalf("unexpected request %d", n)
			}
		}
		repo := newStreamDownloadTestClient(t, fake)

		dest := newRecordingWriterAt(size)
		err := repo.Download(context.Background(), "test-key", dest)
		if err == nil {
			t.Fatal("expected an error")
		}
		if got := fake.requestCount(); got != 2 {
			t.Errorf("got %d requests, want exactly 2 (no further request)", got)
		}
		if got := dest.Bytes()[splitAt:]; !bytes.Equal(got, make([]byte, size-splitAt)) {
			t.Error("destination received bytes from the invalid resumed response")
		}
	})

	t.Run("no ETag with failing body", func(t *testing.T) {
		fake := &streamDownloadFake{t: t}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
			if n != 1 {
				t.Fatalf("unexpected request %d", n)
			}
			writeInitialResponse(w, data, "", splitAt)
		}
		repo := newStreamDownloadTestClient(t, fake)

		dest := newRecordingWriterAt(size)
		err := repo.Download(context.Background(), "test-key", dest)
		if err == nil {
			t.Fatal("expected an error")
		}
		if got := fake.requestCount(); got != 1 {
			t.Errorf("got %d requests, want exactly 1 (no resume without an ETag)", got)
		}
	})
}

// TestS3StreamDownloadRejectsOverlongBody covers "Body longer than its
// length": a resumed response whose Content-Range satisfies offset and
// total but which actually delivers more bytes than remain in the
// object must fail the download with an error matching ErrPermanent,
// write nothing past the object's length, and make no further
// request.
func TestS3StreamDownloadRejectsOverlongBody(t *testing.T) {
	const size = 1000
	const splitAt = 400
	const etag = `"etag-1"`
	data := bigPayload(size)
	extra := bigPayload(600)

	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			writeInitialResponse(w, data, etag, splitAt)
		case 2:
			overlong := append(append([]byte(nil), data[splitAt:]...), extra...)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", splitAt, size-1, size))
			w.Header().Set("Content-Length", strconv.Itoa(len(overlong)))
			w.WriteHeader(http.StatusPartialContent)
			w.Write(overlong)
		default:
			t.Fatalf("unexpected request %d", n)
		}
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !errors.Is(err, ErrPermanent) {
		t.Errorf("err = %v, want errors.Is(err, ErrPermanent)", err)
	}
	if got := fake.requestCount(); got != 2 {
		t.Errorf("got %d requests, want exactly 2 (no further request)", got)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the object's own length")
	}
}

// TestS3StreamDownloadCancellationPreservesCause covers "Cancellation
// during a response body": canceling the caller's context while a raw
// S3 response body is being consumed must terminate transfer work and
// return an error matching the caller's own context error.
func TestS3StreamDownloadCancellationPreservesCause(t *testing.T) {
	const size = 1000
	data := bigPayload(size)
	started := make(chan struct{})
	block := make(chan struct{})
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.Header().Set("ETag", `"etag-1"`)
		w.WriteHeader(http.StatusOK)
		w.Write(data[:1])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(started)
		<-block
	}
	repo := newStreamDownloadTestClient(t, http.HandlerFunc(handler))
	t.Cleanup(func() { close(block) })

	ctx, cancel := context.WithCancel(context.Background())
	dest := newRecordingWriterAt(size)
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

// cancelHidingTransport is a minimal http.RoundTripper rather than a
// real server: even without transfermanager, a real net/http client
// substitutes a canceled connection's read error directly with the
// context's own cancellation cause (see bodyEOFSignal's fn closure in
// net/http/transport.go), making a body-read error that fails to
// unwrap to that cause unreproducible over a real socket. This fake
// instead returns exactly such an error, to prove Download's own join
// (see joinCancellationCause) still recovers the cause.
type cancelHidingTransport struct {
	total   int64
	etag    string
	started chan struct{}
	calls   int32
}

func (rt *cancelHidingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	atomic.AddInt32(&rt.calls, 1)
	header := make(http.Header)
	header.Set("Content-Length", strconv.FormatInt(rt.total, 10))
	header.Set("ETag", rt.etag)
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        header,
		Body:          &cancelHidingBody{ctx: req.Context(), started: rt.started},
		Request:       req,
		ContentLength: rt.total,
	}, nil
}

// cancelHidingBody delivers one byte, then blocks until its context
// is done and returns a plain error unrelated to that cancellation -
// deliberately not wrapping ctx.Err().
type cancelHidingBody struct {
	ctx      context.Context
	started  chan struct{}
	wroteOne bool
}

func (b *cancelHidingBody) Read(p []byte) (int, error) {
	if !b.wroteOne {
		b.wroteOne = true
		p[0] = 'x'
		close(b.started)
		return 1, nil
	}
	<-b.ctx.Done()
	return 0, errors.New("simulated transport failure unrelated to cancellation")
}

func (b *cancelHidingBody) Close() error { return nil }

// TestS3StreamDownloadCancellationJoinsHiddenBodyReadCause covers
// "Cancellation hidden inside a body-read error": when the caller
// cancels while a raw S3 response body is being read and the body
// returns its own read error that does not unwrap to the context
// error, the returned error must still match the caller's context
// error, with no resume request made.
func TestS3StreamDownloadCancellationJoinsHiddenBodyReadCause(t *testing.T) {
	const size = 1000
	transport := &cancelHidingTransport{total: size, etag: `"etag-1"`, started: make(chan struct{})}
	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
		HTTPClient:  &http.Client{Transport: transport},
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("http://fake.invalid")
		o.UsePathStyle = true
	})
	repo := NewS3ObjectRepository(client, "test-bucket")

	ctx, cancel := context.WithCancel(context.Background())
	dest := newRecordingWriterAt(size)
	errCh := make(chan error, 1)
	go func() {
		errCh <- repo.Download(ctx, "test-key", dest)
	}()

	select {
	case <-transport.started:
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
	if got := atomic.LoadInt32(&transport.calls); got != 1 {
		t.Errorf("made %d requests, want exactly 1 (no resume after cancellation)", got)
	}
}

// TestS3StreamDownloadWaitsForDestinationWrites covers "Pending
// writes delay success": if S3 has supplied all bytes but the
// destination's last write is blocked and is subsequently released,
// download success must be reported only after that write returns.
func TestS3StreamDownloadWaitsForDestinationWrites(t *testing.T) {
	const size = 1000
	data := bigPayload(size)
	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		writeInitialResponse(w, data, `"etag-1"`, len(data))
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := &blockingWriterAt{inner: newRecordingWriterAt(size), blockAt: 1, release: make(chan struct{}), entered: make(chan struct{})}

	done := make(chan error, 1)
	go func() {
		done <- repo.Download(context.Background(), "test-key", dest)
	}()

	select {
	case <-dest.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the blocked write to be entered")
	}
	// Download is synchronously blocked inside this very WriteAt call
	// on the goroutine that would otherwise return it: once entered
	// has fired, a non-blocking check is deterministic, not a race
	// against an arbitrary window.
	select {
	case <-done:
		t.Fatal("Download returned before its blocked write was released")
	default:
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

// TestS3StreamDownloadStopsOnWriteError covers "Failure leaves no late
// writes": a destination write failure must be returned without a
// resume request, leaving no writes after Download returns.
func TestS3StreamDownloadStopsOnWriteError(t *testing.T) {
	const size = 4 * downloadCopyBufferSize
	data := bigPayload(size)
	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		writeInitialResponse(w, data, `"etag-1"`, len(data))
	}
	repo := newStreamDownloadTestClient(t, fake)

	failErr := errors.New("simulated destination failure")
	dest := &blockingWriterAt{inner: newRecordingWriterAt(size), failAt: 1, failErr: failErr}

	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected a destination write failure")
	}
	if !errors.Is(err, failErr) {
		t.Errorf("err = %v, want errors.Is(err, failErr)", err)
	}
	if got := fake.requestCount(); got != 1 {
		t.Errorf("got %d requests, want exactly 1 (no resume after a destination failure)", got)
	}

	// Download's writes are synchronous in the calling goroutine (see
	// its doc comment): nothing else can call WriteAt concurrently, so
	// the count is already final the instant Download has returned -
	// no wait is needed to make this check deterministic.
	if got := atomic.LoadInt32(&dest.calls); got != 1 {
		t.Errorf("WriteAt was called %d times, want exactly 1 (no further writes after the failing one)", got)
	}
}

// TestS3StreamDownloadEmptyObject covers "Empty raw object":
// downloading an existing zero-byte object must succeed with zero
// destination bytes.
func TestS3StreamDownloadEmptyObject(t *testing.T) {
	fake := &streamDownloadFake{t: t}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) {
		if n != 1 {
			t.Fatalf("unexpected request %d", n)
		}
		w.Header().Set("Content-Length", "0")
		w.Header().Set("ETag", `"etag-1"`)
		w.WriteHeader(http.StatusOK)
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(0)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download of an empty object: %v", err)
	}
	if got := len(dest.Writes()); got != 0 {
		t.Errorf("destination received %d writes, want 0", got)
	}
}
