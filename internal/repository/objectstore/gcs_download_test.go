package objectstore

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
)

// gcsReadRequest records one request a gcsReadFake received against a
// downloaded object: the Range header and "generation" query parameter
// it carried, for asserting the real SDK's own reopen behavior - never
// anything this test or the adapter constructs itself.
type gcsReadRequest struct {
	rangeHeader string
	generation  string
}

// gcsReadFake serves GET requests for one fixed object through GCS's
// XML read path. By default every request gets a plain full-body 200
// response (obj.NewReader always asks for the whole object, so there
// is never a Range header on the initial request) carrying data, this
// fake's generation/crc/encoding headers - or, if the request itself
// carries a Range header (an SDK reopen recovering after a body
// failure), a 206 response sliced at that offset, matching real GCS
// XML behavior. respond, if set, takes over a given 1-indexed request
// number entirely, for tests that need to fail, truncate, or otherwise
// control a specific request's response.
type gcsReadFake struct {
	data                  []byte
	generation            int64
	crc                   string
	contentEncoding       string
	storedContentEncoding string

	respond func(n int, w http.ResponseWriter, r *http.Request) (handled bool)

	mu       sync.Mutex
	requests []gcsReadRequest
}

func (f *gcsReadFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, gcsReadRequest{
		rangeHeader: r.Header.Get("Range"),
		generation:  r.URL.Query().Get("generation"),
	})
	n := len(f.requests)
	f.mu.Unlock()

	if f.respond != nil && f.respond(n, w, r) {
		return
	}
	f.writeDefault(w, r)
}

func (f *gcsReadFake) writeDefault(w http.ResponseWriter, r *http.Request) {
	if f.generation > 0 {
		w.Header().Set("X-Goog-Generation", strconv.FormatInt(f.generation, 10))
	}
	if f.crc != "" {
		w.Header().Set("X-Goog-Hash", f.crc)
	}
	if f.contentEncoding != "" {
		w.Header().Set("Content-Encoding", f.contentEncoding)
	}
	if f.storedContentEncoding != "" {
		w.Header().Set("X-Goog-Stored-Content-Encoding", f.storedContentEncoding)
	}

	rng := r.Header.Get("Range")
	if rng == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(f.data)))
		w.WriteHeader(http.StatusOK)
		w.Write(f.data)
		return
	}
	start := parseOpenRangeStart(rng)
	if start >= len(f.data) {
		// A recovery request for bytes already past the end of the
		// object: real GCS/HTTP answers an unsatisfiable range with
		// 416, not a 206 carrying an empty body.
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	body := f.data[start:]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(f.data)-1, len(f.data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusPartialContent)
	w.Write(body)
}

// parseOpenRangeStart parses the start offset out of an open-ended
// "bytes=N-" Range header, the only form the SDK's own body-recovery
// reopen ever sends for a full (non-ranged) read.
func parseOpenRangeStart(rng string) int {
	rng = strings.TrimPrefix(rng, "bytes=")
	rng = strings.TrimSuffix(rng, "-")
	n, _ := strconv.Atoi(rng)
	return n
}

func (f *gcsReadFake) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

func (f *gcsReadFake) requestAt(i int) gcsReadRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[i]
}

// writeTruncated writes a response declaring Content-Length len(data)
// but only actually sends data[:n] before returning: net/http detects
// the shortfall and closes the connection, giving the client an
// unexpected-EOF body read error - simulating a body interrupted
// partway through, which the SDK recovers from via reopen.
func writeTruncated(w http.ResponseWriter, data []byte, n int, generation int64) {
	if generation > 0 {
		w.Header().Set("X-Goog-Generation", strconv.FormatInt(generation, 10))
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	w.Write(data[:n])
}

// crc32cHeader returns the X-Goog-Hash header value GCS would send for
// data's actual CRC32C checksum.
func crc32cHeader(data []byte) string {
	sum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	b := []byte{byte(sum >> 24), byte(sum >> 16), byte(sum >> 8), byte(sum)}
	return "crc32c=" + base64.StdEncoding.EncodeToString(b)
}

// crc32cRevPoly is the reversed/reflected Castagnoli polynomial used
// by Go's hash/crc32 table-driven algorithm, needed to run that same
// per-bit update in reverse (see dataWithZeroCRC32C).
const crc32cRevPoly = 0x82F63B78

func crc32cBitStep(c uint32) uint32 {
	if c&1 != 0 {
		return (c >> 1) ^ crc32cRevPoly
	}
	return c >> 1
}

func crc32cInvBitStep(r uint32) uint32 {
	if r&0x80000000 != 0 {
		return ((r ^ crc32cRevPoly) << 1) | 1
	}
	return r << 1
}

func crc32cByteStep(c uint32, b byte) uint32 {
	c ^= uint32(b)
	for i := 0; i < 8; i++ {
		c = crc32cBitStep(c)
	}
	return c
}

func crc32cInvStep8(r uint32) uint32 {
	for i := 0; i < 8; i++ {
		r = crc32cInvBitStep(r)
	}
	return r
}

// dataWithZeroCRC32C appends a 4-byte suffix to base, forged so the
// result's real CRC32C checksum is exactly zero - a valid checksum
// distinct from an absent one (see parseCRC32c's own checkCRC/value
// split). CRC32C with a zero initial value is GF(2)-linear, so
// crc(base||S) = crc(base||0000) xor crc32.Checksum(S) for any 4-byte
// S; the loop below searches for an S satisfying
// crc32.Checksum(S) == crc(base||0000), solving the last byte
// analytically from the other three (a single trailing byte, as one
// might otherwise try, reaches only 256 of 2^32 possible checksums and
// essentially never happens to land on zero).
func dataWithZeroCRC32C(t *testing.T, base []byte) []byte {
	t.Helper()
	table := crc32.MakeTable(crc32.Castagnoli)
	target := crc32.Checksum(append(append([]byte{}, base...), 0, 0, 0, 0), table)
	x := crc32cInvStep8(target)
	for s0 := 0; s0 < 256; s0++ {
		c1 := crc32cByteStep(0, byte(s0))
		for s1 := 0; s1 < 256; s1++ {
			c2 := crc32cByteStep(c1, byte(s1))
			for s2 := 0; s2 < 256; s2++ {
				c3 := crc32cByteStep(c2, byte(s2))
				if c3&0xFFFFFF00 != x&0xFFFFFF00 {
					continue
				}
				s3 := byte(c3) ^ byte(x)
				full := append(append([]byte{}, base...), byte(s0), byte(s1), byte(s2), s3)
				if crc32.Checksum(full, table) == 0 {
					return full
				}
			}
		}
	}
	t.Fatal("test setup bug: no 4-byte suffix found making the CRC32C checksum zero")
	return nil
}

func gzipCompress(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		t.Fatalf("gzip Write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	return buf.Bytes()
}

// gzipCompressWithFlushPoint compresses first followed by rest as one
// gzip stream, flushing after first so that prefix is independently
// decodable (flate.Writer.Flush emits a byte-aligned sync point) -
// returning the full compressed bytes and the byte offset right after
// that flush, so a test can serve the stream in two pieces and prove
// the decoder actually produces output from just the first piece.
func gzipCompressWithFlushPoint(t *testing.T, first, rest []byte) (compressed []byte, flushOffset int) {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(first); err != nil {
		t.Fatalf("gzip Write: %v", err)
	}
	if err := gw.Flush(); err != nil {
		t.Fatalf("gzip Flush: %v", err)
	}
	flushOffset = buf.Len()
	if _, err := gw.Write(rest); err != nil {
		t.Fatalf("gzip Write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	return buf.Bytes(), flushOffset
}

// countingWriterAt counts WriteAt calls, for asserting an empty object
// makes no destination write at all.
type countingWriterAt struct {
	inner *inMemoryWriterAt
	calls int
}

func (w *countingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.calls++
	return w.inner.WriteAt(p, off)
}

// returnTrackingWriterAt wraps a WriterAt and separately counts
// WriteAt calls that have started (entered) versus finished
// (returned), so a test can prove deterministically, the instant
// Download returns, that no call is left mid-flight (entered ==
// returned) - rather than sleeping an arbitrary duration and hoping a
// stray late call would have shown up within it.
type returnTrackingWriterAt struct {
	inner             io.WriterAt
	entered, returned int32

	// sealed, once set via seal(), makes any further WriteAt call
	// record a violation instead of silently succeeding - a write
	// that starts only after Download has returned (which an
	// instantaneous entered==returned check at return cannot catch,
	// since that call simply hasn't started yet) still gets caught,
	// whenever it eventually happens.
	sealed  int32
	lateHit int32
}

func (w *returnTrackingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	atomic.AddInt32(&w.entered, 1)
	defer atomic.AddInt32(&w.returned, 1)
	if atomic.LoadInt32(&w.sealed) == 1 {
		atomic.StoreInt32(&w.lateHit, 1)
	}
	return w.inner.WriteAt(p, off)
}

func (w *returnTrackingWriterAt) seal() { atomic.StoreInt32(&w.sealed, 1) }

// wroteAfterSeal reports whether any WriteAt call landed after seal
// was called.
func (w *returnTrackingWriterAt) wroteAfterSeal() bool {
	return atomic.LoadInt32(&w.lateHit) == 1
}

// downloadGoroutineMarker is the frame runtime.Stack prints for any
// goroutine currently running inside, or "created by",
// (*GCSObjectRepository).Download - including one a buggy Download
// spawned and returned without joining, since the "created by" line
// a spawned goroutine's own stack carries names its creator's frame
// regardless of what that goroutine is doing now.
const downloadGoroutineMarker = "objectstore.(*GCSObjectRepository).Download"

// stackDump returns a full dump of every goroutine's stack,
// growing the buffer until runtime.Stack reports it was not
// truncated - a truncated dump could hide the very frame being
// searched for.
func stackDump() []byte {
	buf := make([]byte, 1<<16)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return buf[:n]
		}
		buf = make([]byte, len(buf)*2)
	}
}

// waitForNoDownloadGoroutine reports whether, within a bounded number
// of attempts, every goroutine stack dump stops mentioning
// downloadGoroutineMarker - proving Download, and anything it may
// have spawned without joining, has fully finished running. It yields
// with runtime.Gosched between attempts instead of sleeping: the
// bound is on scheduling attempts, never on wall-clock time, so the
// test is not calibrated against this (possibly shared, possibly
// loaded) host's actual speed.
func waitForNoDownloadGoroutine() bool {
	const maxAttempts = 2000
	for i := 0; i < maxAttempts; i++ {
		if !bytes.Contains(stackDump(), []byte(downloadGoroutineMarker)) {
			return true
		}
		runtime.Gosched()
	}
	return false
}

// bufferIdentityWriterAt records, for each non-empty WriteAt call, the
// address of the slice's backing array - proving (or disproving) that
// Download reuses the same copy buffer across iterations instead of
// allocating a fresh one each time - and can block one call (1-
// indexed) until release is closed.
type bufferIdentityWriterAt struct {
	inner *inMemoryWriterAt

	blockAt int32
	release chan struct{}

	mu    sync.Mutex
	calls int32
	ptrs  []uintptr
}

func (w *bufferIdentityWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	w.calls++
	n := w.calls
	if len(p) > 0 {
		w.ptrs = append(w.ptrs, uintptr(unsafe.Pointer(&p[0])))
	}
	w.mu.Unlock()

	if w.blockAt != 0 && n == w.blockAt {
		<-w.release
	}
	return w.inner.WriteAt(p, off)
}

// signalingWriterAt closes firstWrite the first time WriteAt is
// called, before forwarding to inner - for detecting that Download
// produced output before a server has finished sending its response.
type signalingWriterAt struct {
	inner      *inMemoryWriterAt
	firstWrite chan struct{}
	once       sync.Once
}

func (w *signalingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.once.Do(func() { close(w.firstWrite) })
	return w.inner.WriteAt(p, off)
}

// shortWriterAt always reports one byte fewer written than supplied,
// with a nil error - the "short count with nil error" destination
// failure shape.
type shortWriterAt struct{}

func (shortWriterAt) WriteAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

// cancelingWriterAt cancels the caller's own context from inside
// WriteAt, synchronously, before returning its own cause - a failure
// unrelated to cancellation on its face, so the only way the caller's
// context cancellation can still show up in Download's returned error
// is if Download itself joins it in (see joinCtxCause), not because
// the SDK happened to wrap context.Canceled into some lower-level
// error on its own.
type cancelingWriterAt struct {
	cancel context.CancelFunc
	err    error
}

func (w *cancelingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.cancel()
	return 0, w.err
}

// faultyBodyRT wraps the *http.Response.Body of every request's
// response in a faultyBody, letting a test inject a deterministic read
// or close failure into the real SDK's body-reading code path without
// controlling the SDK's internals directly.
type faultyBodyRT struct {
	inner http.RoundTripper

	// onlyRequest, if nonzero, confines readFailAfter/readErr to that
	// 1-indexed request only; 0 applies it to every request.
	onlyRequest   int
	readFailAfter int
	readErr       error
	closeErr      error

	n int32
}

func (rt *faultyBodyRT) RoundTrip(req *http.Request) (*http.Response, error) {
	num := int(atomic.AddInt32(&rt.n, 1))
	resp, err := rt.inner.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	resp.Body = &faultyBody{ReadCloser: resp.Body, rt: rt, applyFault: rt.onlyRequest == 0 || rt.onlyRequest == num}
	return resp, nil
}

type faultyBody struct {
	io.ReadCloser
	rt         *faultyBodyRT
	applyFault bool
	read       int
}

func (b *faultyBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.applyFault && b.rt.readFailAfter > 0 && b.read+n >= b.rt.readFailAfter {
		allowed := b.rt.readFailAfter - b.read
		if allowed < 0 {
			allowed = 0
		}
		if allowed > n {
			allowed = n
		}
		b.read += allowed
		return allowed, b.rt.readErr
	}
	b.read += n
	return n, err
}

func (b *faultyBody) Close() error {
	closeErr := b.ReadCloser.Close()
	if b.applyFault && b.rt.closeErr != nil {
		return b.rt.closeErr
	}
	return closeErr
}

// observingRT wraps every response body, recording how many bytes the
// adapter actually pulled from it and whether it was closed - without
// altering any behavior - so a test can assert "the reader was
// closed" or "no body bytes were consumed" directly, instead of only
// inferring it from the returned error.
type observingRT struct {
	inner    http.RoundTripper
	bodyRead int64
	closed   int32
	// splitEOF, if true, turns every (n>0, io.EOF) read this body
	// delivers into (n, nil) immediately followed by a separate
	// (0, io.EOF) read - the shape a premature "stop once every
	// declared byte is seen" bug would miss, since net/http otherwise
	// always returns a known-Content-Length body's final bytes
	// together with io.EOF in one Read call.
	splitEOF bool
}

func (rt *observingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.inner.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	resp.Body = &observingBody{ReadCloser: resp.Body, rt: rt}
	return resp, nil
}

func (rt *observingRT) wasClosed() bool {
	return atomic.LoadInt32(&rt.closed) == 1
}

func (rt *observingRT) bytesRead() int64 {
	return atomic.LoadInt64(&rt.bodyRead)
}

type observingBody struct {
	io.ReadCloser
	rt         *observingRT
	pendingEOF bool
}

func (b *observingBody) Read(p []byte) (int, error) {
	if b.pendingEOF {
		return 0, io.EOF
	}
	n, err := b.ReadCloser.Read(p)
	atomic.AddInt64(&b.rt.bodyRead, int64(n))
	if b.rt.splitEOF && err == io.EOF && n > 0 {
		b.pendingEOF = true
		return n, nil
	}
	return n, err
}

func (b *observingBody) Close() error {
	atomic.StoreInt32(&b.rt.closed, 1)
	return b.ReadCloser.Close()
}

// TestGCSDownloadStreamsSequentially covers "Output precedes complete
// input": a server that flushes a first piece and withholds the rest
// of the same response until the destination receives bytes must
// unblock the destination from only that gated prefix - the old
// io.ReadAll implementation cannot pass this gate, since it would stay
// blocked inside the server's withheld read instead of ever calling
// WriteAt. It also checks the one full-object open: no separate
// metadata request and no initial Range header.
func TestGCSDownloadStreamsSequentially(t *testing.T) {
	const size = 10000
	const gateAfter = 2000
	data := bigPayload(size)
	release := make(chan struct{})

	fake := &gcsReadFake{generation: 1}
	fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
		w.Header().Set("X-Goog-Generation", "1")
		w.WriteHeader(http.StatusOK)
		w.Write(data[:gateAfter])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-release
		w.Write(data[gateAfter:])
		return true
	}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	client := newTestGCSClient(t, srv.URL, nil)
	repo := NewGCSObjectRepository(client, "test-bucket")

	dest := &signalingWriterAt{inner: newInMemoryWriterAt(size), firstWrite: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- repo.Download(context.Background(), "test-key", dest) }()

	select {
	case <-dest.firstWrite:
	case <-time.After(5 * time.Second):
		t.Fatal("Download never wrote a first piece while the rest of the response was withheld - it must be buffering the whole object instead of streaming")
	}

	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Download: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Download did not return after the gate was released")
	}

	if !bytes.Equal(dest.inner.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
	if got := fake.requestCount(); got != 1 {
		t.Errorf("fake received %d requests, want exactly 1 (one full-object open, no separate metadata request)", got)
	}
	if rng := fake.requestAt(0).rangeHeader; rng != "" {
		t.Errorf("expected no Range header on the initial request, got %q", rng)
	}
}

// TestGCSDownloadCopyBoundaries covers "Empty, unknown-length and copy
// boundaries": every byte must land exactly once, Download reads
// through EOF, and an empty object makes no destination write.
func TestGCSDownloadCopyBoundaries(t *testing.T) {
	cases := []struct {
		name    string
		size    int
		chunked bool
	}{
		{"empty", 0, false},
		{"one byte", 1, false},
		{"buffer minus one", gcsDownloadBufferSize - 1, false},
		{"exact buffer", gcsDownloadBufferSize, false},
		{"buffer plus one", gcsDownloadBufferSize + 1, false},
		{"multiple buffers", 3 * gcsDownloadBufferSize, false},
		{"short tail", 3*gcsDownloadBufferSize + 117, false},
		{"unknown length", gcsDownloadBufferSize + 1, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			data := bigPayload(c.size)
			fake := &gcsReadFake{generation: 1}
			fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
				w.Header().Set("X-Goog-Generation", "1")
				if !c.chunked {
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
					w.WriteHeader(http.StatusOK)
					w.Write(data)
					return true
				}
				// No Content-Length and an explicit mid-stream flush
				// forces net/http into chunked transfer encoding - an
				// unknown-length response.
				w.WriteHeader(http.StatusOK)
				mid := len(data) / 2
				w.Write(data[:mid])
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				w.Write(data[mid:])
				return true
			}
			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)
			rt := &observingRT{inner: NewUploadGuardedTransport()}
			client := newTestGCSClient(t, srv.URL, rt)
			repo := NewGCSObjectRepository(client, "test-bucket")

			dest := &countingWriterAt{inner: newInMemoryWriterAt(int64(c.size))}
			if err := repo.Download(context.Background(), "test-key", dest); err != nil {
				t.Fatalf("Download: %v", err)
			}
			if !bytes.Equal(dest.inner.Bytes(), data) {
				t.Error("destination bytes do not match the source object")
			}
			if c.size == 0 && dest.calls != 0 {
				t.Errorf("empty object made %d destination writes, want 0", dest.calls)
			}
			if !rt.wasClosed() {
				t.Error("Download succeeded without closing the reader")
			}
		})
	}
}

// TestGCSDownloadReusesCopyBuffer covers "Destination backpressure
// preserves buffer ownership": while a write is blocked, no further
// WriteAt call may start, and once released, later writes reuse the
// exact same underlying buffer rather than a freshly allocated one.
func TestGCSDownloadReusesCopyBuffer(t *testing.T) {
	data := bigPayload(2 * gcsDownloadBufferSize)
	fake := &gcsReadFake{data: data, generation: 1}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	client := newTestGCSClient(t, srv.URL, nil)
	repo := NewGCSObjectRepository(client, "test-bucket")

	dest := &bufferIdentityWriterAt{inner: newInMemoryWriterAt(int64(len(data))), blockAt: 1, release: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- repo.Download(context.Background(), "test-key", dest) }()

	select {
	case <-done:
		t.Fatal("Download returned before its blocked first write was released")
	case <-time.After(200 * time.Millisecond):
	}
	dest.mu.Lock()
	callsWhileBlocked := dest.calls
	dest.mu.Unlock()
	if callsWhileBlocked != 1 {
		t.Errorf("WriteAt was called %d times while the first write was still blocked, want exactly 1 (no next adapter Read/write may start)", callsWhileBlocked)
	}

	close(dest.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Download: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Download did not return after the blocked write was released")
	}

	if !bytes.Equal(dest.inner.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
	if len(dest.ptrs) < 2 {
		t.Fatalf("got %d WriteAt calls, want at least 2 to prove buffer reuse across iterations", len(dest.ptrs))
	}
	for i, p := range dest.ptrs {
		if p != dest.ptrs[0] {
			t.Errorf("WriteAt call %d received a different underlying buffer than call 0 - the copy buffer was not reused", i)
		}
	}
}

// TestGCSDownloadDestinationFailure covers "Destination failure or
// short write": a destination's own error, or a short count with nil
// error, must fail Download with that cause (or io.ErrShortWrite).
func TestGCSDownloadDestinationFailure(t *testing.T) {
	data := bigPayload(5000)

	t.Run("destination error", func(t *testing.T) {
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		rt := &observingRT{inner: NewUploadGuardedTransport()}
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		wantErr := errors.New("simulated destination failure")
		dest := &blockingWriterAt{inner: newRecordingWriterAt(int64(len(data))), failAt: 1, failErr: wantErr}

		err := repo.Download(context.Background(), "test-key", dest)
		if !errors.Is(err, wantErr) {
			t.Errorf("Download error = %v, want it to wrap %v", err, wantErr)
		}
		if !rt.wasClosed() {
			t.Error("a destination write failure must still close the reader before Download returns")
		}
	})

	t.Run("short write with nil error", func(t *testing.T) {
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		rt := &observingRT{inner: NewUploadGuardedTransport()}
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", shortWriterAt{})
		if !errors.Is(err, io.ErrShortWrite) {
			t.Errorf("Download error = %v, want errors.Is(_, io.ErrShortWrite)", err)
		}
		if !rt.wasClosed() {
			t.Error("a short-write failure must still close the reader before Download returns")
		}
	})
}

// TestGCSDownloadWaitsForDestination covers "Destination write is
// still pending": Download must not return while a write is blocked,
// even once cancellation occurs, and must perform no writes after it
// does return.
func TestGCSDownloadWaitsForDestination(t *testing.T) {
	data := bigPayload(5000)
	fake := &gcsReadFake{data: data, generation: 1}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	client := newTestGCSClient(t, srv.URL, nil)
	repo := NewGCSObjectRepository(client, "test-bucket")

	blocking := &blockingWriterAt{inner: newRecordingWriterAt(int64(len(data))), blockAt: 1, release: make(chan struct{})}
	dest := &returnTrackingWriterAt{inner: blocking}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- repo.Download(ctx, "test-key", dest) }()

	select {
	case <-done:
		t.Fatal("Download returned before its blocked write was released")
	case <-time.After(200 * time.Millisecond):
	}

	cancel()
	select {
	case <-done:
		t.Fatal("Download returned while its write was still blocked, even after cancellation")
	case <-time.After(200 * time.Millisecond):
	}

	close(blocking.release)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error after cancellation")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Download did not return after the blocked write was released")
	}

	// A call count taken once, right at return, cannot by itself prove
	// no write ever starts later - that write just hasn't happened
	// yet. Seal dest first, so any WriteAt call from this point on,
	// however long it takes to actually arrive, is recorded as a
	// violation; then wait (by yielding, never by sleeping) until no
	// goroutine created by Download is still running, which is the
	// only way to know every chance for such a call has passed.
	dest.seal()
	if !waitForNoDownloadGoroutine() {
		t.Fatal("a goroutine created by (*GCSObjectRepository).Download is still running after Download returned")
	}
	if dest.wroteAfterSeal() {
		t.Error("WriteAt was called after Download returned")
	}

	entered := atomic.LoadInt32(&dest.entered)
	returned := atomic.LoadInt32(&dest.returned)
	if entered != returned {
		t.Errorf("%d WriteAt call(s) still in flight when Download returned (entered=%d, returned=%d)", entered-returned, entered, returned)
	}
	if got := atomic.LoadInt32(&blocking.calls); got != 1 {
		t.Errorf("WriteAt was called %d times, want exactly 1", got)
	}
}

// TestGCSDownloadCancellationClosesReader covers "Cancellation before
// or during transfer": the error must match the caller's context
// error for a pre-canceled call (no request, no write), a cancellation
// during the blocked open, during active body consumption, and during
// an SDK recovery attempt.
func TestGCSDownloadCancellationClosesReader(t *testing.T) {
	t.Run("pre-cancel", func(t *testing.T) {
		var reqs int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { atomic.AddInt32(&reqs, 1) }))
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := repo.Download(ctx, "test-key", newInMemoryWriterAt(0))
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
		}
		if got := atomic.LoadInt32(&reqs); got != 0 {
			t.Errorf("server received %d requests for an already-canceled context, want 0", got)
		}
	})

	t.Run("blocked open", func(t *testing.T) {
		started := make(chan struct{})
		block := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(started)
			<-block
		}))
		t.Cleanup(func() { close(block); srv.Close() })
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- repo.Download(ctx, "test-key", newInMemoryWriterAt(0)) }()

		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the open request to reach the server")
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Download did not return after cancellation during open")
		}
	})

	t.Run("active body", func(t *testing.T) {
		data := bigPayload(5000)
		block := make(chan struct{})
		handler := func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Goog-Generation", "1")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			w.Write(data[:1])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-block
		}
		srv := httptest.NewServer(http.HandlerFunc(handler))
		t.Cleanup(func() { close(block); srv.Close() })
		rt := &observingRT{inner: NewUploadGuardedTransport()}
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		ctx, cancel := context.WithCancel(context.Background())
		// Sync on the first destination write, not the server having
		// flushed something: a flushed response can still be in
		// flight when the server-side handler observes it, so the
		// client may not yet have parsed response headers - canceling
		// at that point could land in NewReader's open instead of
		// active body consumption. The first WriteAt only happens
		// once the adapter has actually read a body byte.
		dest := &signalingWriterAt{inner: newInMemoryWriterAt(int64(len(data))), firstWrite: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- repo.Download(ctx, "test-key", dest) }()

		select {
		case <-dest.firstWrite:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the first destination write")
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Download did not return promptly after cancellation")
		}
		if !rt.wasClosed() {
			t.Error("cancellation during an active body must close the reader before Download returns")
		}
	})

	t.Run("SDK-recovery cancellation", func(t *testing.T) {
		data := bigPayload(5000)
		var reqs int32
		reopenBlocked := make(chan struct{})
		var reopenBlockedOnce sync.Once
		block := make(chan struct{})
		handler := func(w http.ResponseWriter, r *http.Request) {
			n := atomic.AddInt32(&reqs, 1)
			w.Header().Set("X-Goog-Generation", "1")
			if n == 1 {
				writeTruncated(w, data, 1, 0)
				return
			}
			reopenBlockedOnce.Do(func() { close(reopenBlocked) })
			<-block
		}
		srv := httptest.NewServer(http.HandlerFunc(handler))
		t.Cleanup(func() { close(block); srv.Close() })
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- repo.Download(ctx, "test-key", newInMemoryWriterAt(int64(len(data)))) }()

		select {
		case <-reopenBlocked:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the SDK's reopen request to reach the server")
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Download did not return promptly after cancellation during SDK recovery")
		}
	})

	t.Run("caller's own cancellation cause survives a failure unrelated to it", func(t *testing.T) {
		// Every subtest above cancels from the test's own goroutine,
		// racing against whatever the real SDK happens to be doing;
		// in each case the SDK's own error already wraps
		// context.Canceled on its own, so this cannot distinguish
		// joinCtxCause actually joining the caller's cause from a
		// no-op. Cancel synchronously from inside the destination
		// write instead, so the triggering cause (a plain destination
		// error) has nothing to do with cancellation on its own.
		data := bigPayload(5000)
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		ctx, cancel := context.WithCancel(context.Background())
		writeErr := errors.New("destination failure unrelated to cancellation")
		dest := &cancelingWriterAt{cancel: cancel, err: writeErr}

		err := repo.Download(ctx, "test-key", dest)
		if !errors.Is(err, writeErr) {
			t.Errorf("err = %v, want errors.Is(err, writeErr)", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want errors.Is(err, context.Canceled): the caller's own cancellation must still be joined in", err)
		}
	})
}

// TestGCSDownloadReadAndCloseFailures covers "Read and reader-close
// failures retain their causes": a terminal error alongside positive
// bytes, a reader-close failure after a clean EOF, and a read/write
// failure followed by a close failure must all preserve every
// applicable cause.
func TestGCSDownloadReadAndCloseFailures(t *testing.T) {
	t.Run("terminal error alongside positive bytes", func(t *testing.T) {
		// readFailAfter lands exactly at the object's end, so the SDK's
		// own reopen (triggered by the injected fault) requests bytes
		// starting at an offset already past the object - which the
		// fake, like real GCS, answers with an unsatisfiable-range
		// 416: a genuinely terminal failure, not one the SDK papers
		// over by continuing to read further (there is nothing left to
		// read), landing together with the bytes already delivered in
		// this same Read call.
		data := bigPayload(2000)
		readErr := errors.New("injected body read fault")
		rt := &faultyBodyRT{inner: NewUploadGuardedTransport(), onlyRequest: 1, readFailAfter: len(data), readErr: readErr}
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("expected an error: the reopen past the object's end must fail terminally")
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("err = %v, want errors.Is(_, ErrPermanent) for the 416 reopen failure", err)
		}
	})

	t.Run("reader close fails after clean EOF", func(t *testing.T) {
		data := bigPayload(2000)
		closeErr := errors.New("injected close fault")
		rt := &faultyBodyRT{inner: NewUploadGuardedTransport(), onlyRequest: 1, closeErr: closeErr}
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		err := repo.Download(context.Background(), "test-key", dest)
		if !errors.Is(err, closeErr) {
			t.Errorf("err = %v, want errors.Is(err, closeErr)", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("every byte should have been written before the close-only failure")
		}
	})

	t.Run("read and write failures survive a close failure too", func(t *testing.T) {
		data := bigPayload(2000)
		readErr := errors.New("injected body read fault")
		closeErr := errors.New("injected close fault")
		rt := &faultyBodyRT{inner: NewUploadGuardedTransport(), onlyRequest: 1, readFailAfter: len(data), readErr: readErr, closeErr: closeErr}
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		writeErr := errors.New("simulated destination failure")
		dest := &blockingWriterAt{inner: newRecordingWriterAt(int64(len(data))), failAt: 1, failErr: writeErr}

		err := repo.Download(context.Background(), "test-key", dest)
		if !errors.Is(err, writeErr) {
			t.Errorf("err = %v, want errors.Is(err, writeErr)", err)
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("err = %v, want errors.Is(_, ErrPermanent) for the 416 reopen failure alongside the write failure", err)
		}
		if !errors.Is(err, closeErr) {
			t.Errorf("err = %v, want errors.Is(err, closeErr)", err)
		}
	})
}

// TestGCSDownloadSDKResumesBody covers "SDK resumes a failed response
// body": a body interrupted and reopened at the bytes already seen
// must complete with exact output and no duplicate bytes when
// recovery succeeds cleanly between two completed reads; the pinned
// SDK's own double-counting limitation when a reopen instead occurs
// within one single adapter Read call must still propagate as a
// failure, not be hidden or retried further; and a terminal reopen
// failure must remain an operation failure.
func TestGCSDownloadSDKResumesBody(t *testing.T) {
	t.Run("clean recovery between completed reads", func(t *testing.T) {
		data := bigPayload(2 * gcsDownloadBufferSize)
		fake := &gcsReadFake{data: data, generation: 42, crc: crc32cHeader(data)}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			if n == 1 {
				writeTruncated(w, data, gcsDownloadBufferSize, 42)
				return true
			}
			return false
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		if err := repo.Download(context.Background(), "test-key", dest); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the source object - recovery must not duplicate or drop bytes")
		}
		if got := fake.requestCount(); got != 2 {
			t.Fatalf("got %d requests, want exactly 2 (initial open + one SDK recovery)", got)
		}
	})

	t.Run("recovery within one adapter Read exposes the pinned CRC double-count limitation", func(t *testing.T) {
		data := bigPayload(2000)
		readErr := errors.New("injected mid-body fault")
		rt := &faultyBodyRT{inner: NewUploadGuardedTransport(), onlyRequest: 1, readFailAfter: 500, readErr: readErr}
		fake := &gcsReadFake{data: data, generation: 1, crc: crc32cHeader(data)}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("expected the double-counted CRC to fail the download - this is a documented pinned-SDK limitation, not something this adapter papers over")
		}
	})

	t.Run("terminal reopen failure remains an operation failure", func(t *testing.T) {
		data := bigPayload(2 * gcsDownloadBufferSize)
		fake := &gcsReadFake{data: data, generation: 42}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			if n == 1 {
				writeTruncated(w, data, gcsDownloadBufferSize, 42)
				return true
			}
			w.WriteHeader(http.StatusForbidden)
			return true
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("expected a terminal reopen failure")
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("err = %v, want errors.Is(_, ErrPermanent) for a 403 reopen", err)
		}
		if got := fake.requestCount(); got != 2 {
			t.Errorf("got %d requests, want exactly 2 (no further retry against latest)", got)
		}
	})
}

// TestGCSDownloadPinsGeneration covers "Replacement after the first
// response": an SDK recovery request must select the generation
// captured from the first response, a retained generation completes
// with exact bytes, and an unavailable generation fails without
// retrying against latest.
func TestGCSDownloadPinsGeneration(t *testing.T) {
	t.Run("retained generation completes recovery with exact bytes", func(t *testing.T) {
		data := bigPayload(2 * gcsDownloadBufferSize)
		fake := &gcsReadFake{data: data, generation: 42}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			if n == 1 {
				writeTruncated(w, data, gcsDownloadBufferSize, 42)
				return true
			}
			return false
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		if err := repo.Download(context.Background(), "test-key", dest); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the source object")
		}
		if got := fake.requestCount(); got != 2 {
			t.Fatalf("got %d requests, want exactly 2", got)
		}
		second := fake.requestAt(1)
		if second.generation != "42" {
			t.Errorf("recovery request generation query = %q, want %q", second.generation, "42")
		}
		wantRange := fmt.Sprintf("bytes=%d-", gcsDownloadBufferSize)
		if second.rangeHeader != wantRange {
			t.Errorf("recovery request Range = %q, want %q", second.rangeHeader, wantRange)
		}
	})

	t.Run("unavailable generation fails without retrying against latest", func(t *testing.T) {
		data := bigPayload(2 * gcsDownloadBufferSize)
		fake := &gcsReadFake{data: data, generation: 42}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			if n == 1 {
				writeTruncated(w, data, gcsDownloadBufferSize, 42)
				return true
			}
			// The pinned generation is gone: GCS answers a generation-
			// qualified recovery request with a bare 404, never
			// silently serving the latest generation instead.
			w.WriteHeader(http.StatusNotFound)
			return true
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("expected an error when the pinned generation is unavailable")
		}
		if got := fake.requestCount(); got != 2 {
			t.Errorf("got %d requests, want exactly 2 (no further retry/reopen against latest)", got)
		}
	})
}

// TestGCSDownloadRejectsUnpinnedReader covers "Reader has no usable
// generation pin": a missing, zero, or negative generation must fail
// Download before any body read or destination write, closing the
// reader and never retrying.
func TestGCSDownloadRejectsUnpinnedReader(t *testing.T) {
	cases := []struct{ name, header string }{
		{"missing", ""},
		{"zero", "0"},
		{"negative", "-5"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			data := bigPayload(1000)
			var reqs int32
			handler := func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&reqs, 1)
				if c.header != "" {
					w.Header().Set("X-Goog-Generation", c.header)
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.WriteHeader(http.StatusOK)
				w.Write(data)
			}
			srv := httptest.NewServer(http.HandlerFunc(handler))
			t.Cleanup(srv.Close)
			rt := &observingRT{inner: NewUploadGuardedTransport()}
			client := newTestGCSClient(t, srv.URL, rt)
			repo := NewGCSObjectRepository(client, "test-bucket")

			dest := &countingWriterAt{inner: newInMemoryWriterAt(int64(len(data)))}
			err := repo.Download(context.Background(), "test-key", dest)
			if err == nil {
				t.Fatal("expected an error for an unpinned reader")
			}
			if dest.calls != 0 {
				t.Errorf("expected no destination writes, got %d", dest.calls)
			}
			if got := atomic.LoadInt32(&reqs); got != 1 {
				t.Errorf("server received %d requests, want exactly 1 (no retry against latest)", got)
			}
			if got := rt.bytesRead(); got != 0 {
				t.Errorf("adapter consumed %d body bytes before rejecting the unpinned reader, want 0", got)
			}
		})
	}
}

// TestGCSDownloadVerifiesCRC32C covers "SDK whole-object checksum
// gates success": exact content with a valid checksum succeeds, one
// corrupted byte fails with the SDK's own checksum error even for an
// exact-buffer-multiple body, a real zero checksum is still checked
// (not treated as absent), and an absent checksum header retains the
// SDK's existing unchecked behavior.
func TestGCSDownloadVerifiesCRC32C(t *testing.T) {
	t.Run("exact content with a valid checksum succeeds", func(t *testing.T) {
		data := bigPayload(5000)
		fake := &gcsReadFake{data: data, generation: 1, crc: crc32cHeader(data)}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		if err := repo.Download(context.Background(), "test-key", dest); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the source object")
		}
	})

	t.Run("one corrupted byte fails on an exact-buffer-multiple body", func(t *testing.T) {
		data := bigPayload(3 * gcsDownloadBufferSize)
		corrupted := append([]byte{}, data...)
		corrupted[0] ^= 0xFF
		fake := &gcsReadFake{data: data, generation: 1, crc: crc32cHeader(corrupted)}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("expected a CRC mismatch error")
		}
	})

	t.Run("corruption is still caught when EOF arrives on a separate read", func(t *testing.T) {
		// With a known Content-Length, net/http always returns the
		// final bytes together with io.EOF in one Read call, so the
		// final-chunk CRC check already fires inline above without
		// needing to loop again. That shape alone cannot distinguish
		// "read through SDK EOF" from "stop once every declared byte
		// is written": splitting the last (n, io.EOF) into (n, nil)
		// then a separate (0, io.EOF) forces a further adapter Read
		// call - the one a premature-stop bug would skip - and that
		// is exactly where this exact-buffer-multiple corruption
		// would otherwise go undetected.
		data := bigPayload(3 * gcsDownloadBufferSize)
		corrupted := append([]byte{}, data...)
		corrupted[0] ^= 0xFF
		fake := &gcsReadFake{data: data, generation: 1, crc: crc32cHeader(corrupted)}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		rt := &observingRT{inner: NewUploadGuardedTransport(), splitEOF: true}
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("corrupted exact-buffer-multiple body accepted: Download stopped before SDK EOF/CRC check")
		}
	})

	t.Run("a real zero checksum is still checked", func(t *testing.T) {
		data := dataWithZeroCRC32C(t, bigPayload(999))
		fake := &gcsReadFake{data: data, generation: 1, crc: crc32cHeader(data)}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		if err := repo.Download(context.Background(), "test-key", dest); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the source object")
		}
	})

	t.Run("absent checksum header retains unchecked behavior", func(t *testing.T) {
		data := bigPayload(5000)
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		if err := repo.Download(context.Background(), "test-key", dest); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the source object")
		}
	})
}

// TestGCSDownloadPreservesTranscoding covers "Gzip compatibility":
// Download must produce the previous decoded representation whether
// the transport or the server performed the decompression, and a
// server-transcoded object that replays its full body on recovery
// (ignoring Range) must still complete with exact output and no
// duplicate bytes.
func TestGCSDownloadPreservesTranscoding(t *testing.T) {
	t.Run("transport-decoded gzip", func(t *testing.T) {
		data := bigPayload(50000)
		compressed := gzipCompress(t, data)
		fake := &gcsReadFake{}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			w.Header().Set("X-Goog-Generation", "1")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
			// The real X-Goog-Hash describes the stored (encoded)
			// bytes, never the decoded output: this header's CRC32C
			// is of compressed, not data.
			w.Header().Set("X-Goog-Hash", crc32cHeader(compressed))
			w.Header().Set("Content-Length", strconv.Itoa(len(compressed)))
			w.WriteHeader(http.StatusOK)
			w.Write(compressed)
			return true
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		if err := repo.Download(context.Background(), "test-key", dest); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the decoded object")
		}
	})

	t.Run("transport-decoded gzip produces output before full input", func(t *testing.T) {
		data := bigPayload(50000)
		half := len(data) / 2
		compressed, flushOffset := gzipCompressWithFlushPoint(t, data[:half], data[half:])
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseGate := func() { releaseOnce.Do(func() { close(release) }) }
		fake := &gcsReadFake{}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			w.Header().Set("X-Goog-Generation", "1")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(compressed)))
			w.WriteHeader(http.StatusOK)
			w.Write(compressed[:flushOffset])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-release
			w.Write(compressed[flushOffset:])
			return true
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		// Registered after the above - Cleanup runs LIFO - so this
		// releases the handler's gate before Close waits for it, even
		// if a failed assertion below never reaches the releaseGate()
		// call on the success path.
		t.Cleanup(releaseGate)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := &signalingWriterAt{inner: newInMemoryWriterAt(int64(len(data))), firstWrite: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- repo.Download(context.Background(), "test-key", dest) }()

		select {
		case <-dest.firstWrite:
		case <-time.After(5 * time.Second):
			t.Fatal("Download never wrote a first piece while the rest of the compressed response was withheld")
		}

		releaseGate()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Download: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Download did not return after the gate was released")
		}
		if !bytes.Equal(dest.inner.Bytes(), data) {
			t.Error("destination bytes do not match the decoded object")
		}
	})

	t.Run("cancellation during gzip body consumption closes the reader", func(t *testing.T) {
		data := bigPayload(50000)
		half := len(data) / 2
		compressed, flushOffset := gzipCompressWithFlushPoint(t, data[:half], data[half:])
		block := make(chan struct{})
		fake := &gcsReadFake{}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			w.Header().Set("X-Goog-Generation", "1")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(compressed)))
			w.WriteHeader(http.StatusOK)
			w.Write(compressed[:flushOffset])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-block
			return true
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(func() { close(block); srv.Close() })
		rt := &observingRT{inner: NewUploadGuardedTransport()}
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		ctx, cancel := context.WithCancel(context.Background())
		dest := &signalingWriterAt{inner: newInMemoryWriterAt(int64(len(data))), firstWrite: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- repo.Download(ctx, "test-key", dest) }()

		select {
		case <-dest.firstWrite:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the first destination write")
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want errors.Is(err, context.Canceled)", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Download did not return promptly after cancellation")
		}
		if !rt.wasClosed() {
			t.Error("cancellation during gzip body consumption must close the reader before Download returns")
		}
	})

	t.Run("server-transcoded body replayed in full on recovery", func(t *testing.T) {
		data := bigPayload(2 * gcsDownloadBufferSize)
		fake := &gcsReadFake{}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			w.Header().Set("X-Goog-Generation", "7")
			w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
			if n == 1 {
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.WriteHeader(http.StatusOK)
				w.Write(data[:gcsDownloadBufferSize])
				return true
			}
			// Per design Part 2.4: GCS may ignore Range for a
			// transcoded object and replay the full decoded body; the
			// SDK detects X-Goog-Stored-Content-Encoding and skips the
			// bytes it already saw.
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			w.Write(data)
			return true
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		dest := newInMemoryWriterAt(int64(len(data)))
		if err := repo.Download(context.Background(), "test-key", dest); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if !bytes.Equal(dest.Bytes(), data) {
			t.Error("destination bytes do not match the decoded object - the replayed prefix must be skipped, not duplicated")
		}
		if got := fake.requestCount(); got != 2 {
			t.Errorf("got %d requests, want exactly 2", got)
		}
	})
}

func jsonErrorHandler(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
		fmt.Fprintf(w, `{"error":{"code":%d,"message":"fault"}}`, code)
	}
}

// TestGCSDownloadClassifiesSDKFailures covers "GCS raw reader errors":
// a missing resource, 403, 412, or 416 at open must classify
// permanent with no whole-download retry; a transient failure stays
// unmarked and is bounded only by the test client's own configured
// attempts; and caller cancellation always remains matchable and never
// classifies permanent.
func TestGCSDownloadClassifiesSDKFailures(t *testing.T) {
	t.Run("open failures classify permanent with no retry", func(t *testing.T) {
		cases := []struct {
			name    string
			handler http.HandlerFunc
		}{
			{"bare XML 404 (missing resource)", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) }},
			{"403", jsonErrorHandler(403)},
			{"412", jsonErrorHandler(412)},
			{"416", jsonErrorHandler(416)},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				var reqs int32
				handler := func(w http.ResponseWriter, r *http.Request) {
					atomic.AddInt32(&reqs, 1)
					c.handler(w, r)
				}
				srv := httptest.NewServer(http.HandlerFunc(handler))
				t.Cleanup(srv.Close)
				client := newTestGCSClient(t, srv.URL, nil)
				repo := NewGCSObjectRepository(client, "test-bucket")

				err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(0))
				if err == nil {
					t.Fatal("expected an error")
				}
				if !errors.Is(err, ErrPermanent) {
					t.Errorf("err = %v, want errors.Is(_, ErrPermanent)", err)
				}
				if got := atomic.LoadInt32(&reqs); got != 1 {
					t.Errorf("server received %d requests, want exactly 1 (no whole-download retry after a terminal error)", got)
				}
			})
		}
	})

	t.Run("transient failures stay unmarked and bounded by the test client's own max attempts", func(t *testing.T) {
		var reqs int32
		handler := func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&reqs, 1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		srv := httptest.NewServer(http.HandlerFunc(handler))
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		client.SetRetry(storage.WithMaxAttempts(3))
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(0))
		if err == nil {
			t.Fatal("expected an error after exhausting the test client's bounded attempts")
		}
		if errors.Is(err, ErrPermanent) {
			t.Errorf("a transient 503 must never classify permanent, got: %v", err)
		}
		if got := atomic.LoadInt32(&reqs); got != 3 {
			t.Errorf("server received %d requests, want exactly 3 (the test client's own configured max attempts)", got)
		}
	})

	t.Run("caller cancellation remains matchable", func(t *testing.T) {
		var reqs int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { atomic.AddInt32(&reqs, 1) }))
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := repo.Download(ctx, "test-key", newInMemoryWriterAt(0))
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want errors.Is(_, context.Canceled)", err)
		}
		if errors.Is(err, ErrPermanent) {
			t.Errorf("a caller cancellation must never classify permanent, got: %v", err)
		}
		if got := atomic.LoadInt32(&reqs); got != 0 {
			t.Errorf("server received %d requests for an already-canceled context, want 0", got)
		}
	})

	t.Run("body consumption/reopen failure classifies permanent", func(t *testing.T) {
		data := bigPayload(2 * gcsDownloadBufferSize)
		fake := &gcsReadFake{data: data, generation: 42}
		fake.respond = func(n int, w http.ResponseWriter, r *http.Request) bool {
			if n == 1 {
				writeTruncated(w, data, gcsDownloadBufferSize, 42)
				return true
			}
			// The reopen itself fails with a permanent status.
			w.WriteHeader(http.StatusForbidden)
			return true
		}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, nil)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("expected a body-reopen failure")
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("err = %v, want errors.Is(_, ErrPermanent) for a 403 reopen", err)
		}
	})

	t.Run("reader Close failure classifies permanent", func(t *testing.T) {
		data := bigPayload(2000)
		rt := &faultyBodyRT{inner: NewUploadGuardedTransport(), onlyRequest: 1, closeErr: &googleapi.Error{Code: 403}}
		fake := &gcsReadFake{data: data, generation: 1}
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)
		client := newTestGCSClient(t, srv.URL, rt)
		repo := NewGCSObjectRepository(client, "test-bucket")

		err := repo.Download(context.Background(), "test-key", newInMemoryWriterAt(int64(len(data))))
		if err == nil {
			t.Fatal("expected a reader-close failure")
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("err = %v, want errors.Is(_, ErrPermanent) for a 403 Close failure", err)
		}
	})
}
