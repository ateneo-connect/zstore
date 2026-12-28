package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// s3Request records one HeadObject or GetObject request a
// streamDownloadFake received: its method, and (for GetObject) its
// Range and If-Match headers, each "" if absent.
type s3Request struct {
	method, rangeHeader, ifMatch string
}

// streamDownloadFake serves HeadObject and ranged GetObject requests
// for exercising S3ObjectRepository.Download's three-stream behavior
// against a local server. head handles every HeadObject request; get
// handles every GetObject request, given the request's own range end
// (stable across that stream's resumes, since only the start moves)
// and that end's 1-indexed attempt count.
type streamDownloadFake struct {
	t *testing.T

	mu                           sync.Mutex
	requests                     []s3Request
	getAttemptsByEnd             map[int64]int
	getInFlight, peakGetInFlight int

	head func(w http.ResponseWriter, r *http.Request)
	get  func(end int64, attempt int, w http.ResponseWriter, r *http.Request)
}

func (f *streamDownloadFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, s3Request{method: r.Method, rangeHeader: r.Header.Get("Range"), ifMatch: r.Header.Get("If-Match")})
	f.mu.Unlock()

	if r.Method == http.MethodHead {
		f.head(w, r)
		return
	}

	_, end, ok := parseRequestRange(r.Header.Get("Range"))
	if !ok {
		f.t.Fatalf("GetObject without a parseable Range header: %q", r.Header.Get("Range"))
	}

	f.mu.Lock()
	f.getInFlight++
	if f.getInFlight > f.peakGetInFlight {
		f.peakGetInFlight = f.getInFlight
	}
	f.getAttemptsByEnd[end]++
	attempt := f.getAttemptsByEnd[end]
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.getInFlight--
		f.mu.Unlock()
	}()

	f.get(end, attempt, w, r)
}

func (f *streamDownloadFake) requests_() []s3Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]s3Request(nil), f.requests...)
}

func (f *streamDownloadFake) headCount() int {
	n := 0
	for _, r := range f.requests_() {
		if r.method == http.MethodHead {
			n++
		}
	}
	return n
}

func (f *streamDownloadFake) getRequests() []s3Request {
	var out []s3Request
	for _, r := range f.requests_() {
		if r.method != http.MethodHead {
			out = append(out, r)
		}
	}
	return out
}

func (f *streamDownloadFake) peakGets() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peakGetInFlight
}

func newStreamDownloadFake(t *testing.T) *streamDownloadFake {
	return &streamDownloadFake{t: t, getAttemptsByEnd: map[int64]int{}}
}

// newStreamDownloadTestClient builds an *S3ObjectRepository whose
// requests all go to a local httptest server running handler.
func newStreamDownloadTestClient(t *testing.T, handler http.Handler) *S3ObjectRepository {
	t.Helper()
	client, _ := newTestS3Client(t, handler)
	repo := NewS3ObjectRepository(client, "test-bucket")
	return &repo
}

// parseRequestRange parses a request's Range header of the form
// "bytes=start-end", as every GetObject in a raw download sends.
func parseRequestRange(rangeHeader string) (start, end int64, ok bool) {
	rangeHeader = strings.TrimPrefix(rangeHeader, "bytes=")
	startStr, endStr, ok := strings.Cut(rangeHeader, "-")
	if !ok {
		return 0, 0, false
	}
	start, err1 := strconv.ParseInt(startStr, 10, 64)
	end, err2 := strconv.ParseInt(endStr, 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return start, end, true
}

// writeHeadResponse writes a HeadObject response reporting size and
// etag (the ETag header omitted if etag is "").
func writeHeadResponse(w http.ResponseWriter, size int64, etag string) {
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.WriteHeader(http.StatusOK)
}

// writeRangedResponse writes a 206 response for the inclusive range
// data[start:end+1], reporting total via Content-Range, delivering
// only deliver bytes of it (the rest, if deliver < 0).
func writeRangedResponse(w http.ResponseWriter, data []byte, start, end, total int64, deliver int) {
	body := data[start : end+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusPartialContent)
	if deliver < 0 || deliver > len(body) {
		deliver = len(body)
	}
	w.Write(body[:deliver])
}

// streamBounds returns the inclusive start/end byte range production
// stream i of n uses for an object of the given total size - the same
// formula Download itself uses, so tests can compute expected ranges
// without duplicating magic numbers.
func streamBounds(i, n int, total int64) (start, end int64) {
	start = int64(i) * total / int64(n)
	end = int64(i+1)*total/int64(n) - 1
	return start, end
}

// writeRecord is one WriteAt call a recordingWriterAt observed.
type writeRecord struct {
	off int64
	n   int
}

// recordingWriterAt is an io.WriterAt over a fixed-size buffer that
// also records every call's offset and length, for checking exact
// downloaded bytes and the shape of the writes that produced them.
// Safe for concurrent use, since up to rawDownloadStreams streams
// write to it at once.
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
// WriteAt call (1-indexed, across every concurrent caller) until
// release is closed, and failing with failErr on any call at or
// after failAt - for exercising pending-write and stop-before-return
// semantics. If entered is non-nil, it is closed exactly once, right
// before the blockAt call starts blocking, so a caller can wait for
// that moment instead of a sleep.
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

// lateWriteDest wraps a recordingWriterAt, blocking the write at
// exactly blockOff until release is closed (signalling entered first,
// so a caller can wait for that moment instead of a sleep), and
// counting any write that completes after returned is set - for
// proving Download waits for every stream, including one still
// blocked inside WriteAt itself (not just inside a body read), before
// reporting its result, and performs no write afterward.
//
// If failErr is non-nil, the write at exactly failOff fails with it
// instead of completing - but only once entered has already fired,
// so a test can be sure the blockOff write is genuinely stuck first.
// If writeDone is non-nil, it is closed right after the released
// blockOff write completes, so a caller can wait deterministically
// for that completion instead of polling late.
type lateWriteDest struct {
	inner    *recordingWriterAt
	blockOff int64
	entered  chan struct{}
	release  chan struct{}

	failOff   int64
	failErr   error
	writeDone chan struct{}

	enterOnce sync.Once
	doneOnce  sync.Once
	returned  atomic.Bool
	late      atomic.Int32
}

func (d *lateWriteDest) WriteAt(p []byte, off int64) (int, error) {
	defer func() {
		if d.returned.Load() {
			d.late.Add(1)
		}
	}()
	if d.failErr != nil && off == d.failOff {
		<-d.entered
		return 0, d.failErr
	}
	if off == d.blockOff {
		d.enterOnce.Do(func() { close(d.entered) })
		<-d.release
	}
	n, err := d.inner.WriteAt(p, off)
	if off == d.blockOff && d.writeDone != nil {
		d.doneOnce.Do(func() { close(d.writeDone) })
	}
	return n, err
}

// TestS3StreamDownloadUsesThreeRangedStreams covers "Raw download
// ranges and concurrency": a download of a large object without
// faults must issue exactly one HeadObject and exactly
// rawDownloadStreams GetObject requests, each with If-Match set to
// the HeadObject ETag and an inclusive Range; the ranges must be
// contiguous, non-overlapping, cover the whole object, and differ in
// length by at most one byte; the peak of in-flight GetObject
// requests must be exactly rawDownloadStreams; within each range,
// writes must land at strictly increasing, contiguous offsets, none
// larger than 32768 bytes; the destination must hold the exact object
// bytes.
func TestS3StreamDownloadUsesThreeRangedStreams(t *testing.T) {
	const size = 12*1024*1024 + 7 // > 12 MiB, not a multiple of the copy buffer
	const etag = `"etag-1"`
	data := bigPayload(size)

	// The spec fixes the stream count at the literal 3, independent
	// of whatever rawDownloadStreams happens to be set to; also pin
	// the constant itself, so a future change to it cannot silently
	// change the stream count this scenario actually requires.
	const wantStreams = 3
	if rawDownloadStreams != wantStreams {
		t.Errorf("rawDownloadStreams = %d, want %d", rawDownloadStreams, wantStreams)
	}

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	gate := newConcurrencyGate(wantStreams)
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		gate.enter()
		defer gate.leave()
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		writeRangedResponse(w, data, start, end, size, -1)
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}
	if got := fake.headCount(); got != 1 {
		t.Errorf("got %d HeadObject requests, want exactly 1", got)
	}
	gets := fake.getRequests()
	if got := len(gets); got != wantStreams {
		t.Fatalf("got %d GetObject requests, want exactly %d", got, wantStreams)
	}
	if peak := gate.peakInFlight(); peak != wantStreams {
		t.Errorf("peak simultaneously in-flight GetObject requests = %d, want exactly %d", peak, wantStreams)
	}

	type byteRange struct{ start, end int64 }
	var ranges []byteRange
	for _, g := range gets {
		if g.ifMatch != etag {
			t.Errorf("GetObject If-Match = %q, want %q", g.ifMatch, etag)
		}
		start, end, ok := parseRequestRange(g.rangeHeader)
		if !ok {
			t.Fatalf("unparseable Range header %q", g.rangeHeader)
		}
		ranges = append(ranges, byteRange{start, end})
	}
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].start < ranges[j].start })

	var wantStart int64
	minLen, maxLen := int64(-1), int64(-1)
	for _, rg := range ranges {
		if rg.start != wantStart {
			t.Errorf("range starts at %d, want %d (contiguous)", rg.start, wantStart)
		}
		length := rg.end - rg.start + 1
		if minLen == -1 || length < minLen {
			minLen = length
		}
		if length > maxLen {
			maxLen = length
		}
		wantStart = rg.end + 1
	}
	if wantStart != size {
		t.Errorf("ranges cover %d bytes, want %d", wantStart, size)
	}
	if maxLen-minLen > 1 {
		t.Errorf("range lengths differ by %d bytes, want at most 1", maxLen-minLen)
	}

	// The spec fixes the per-write bound at 32768 bytes, independent
	// of whatever downloadCopyBufferSize happens to be set to; also
	// pin the constant itself, so a future change to it cannot
	// silently raise the bound this scenario actually requires.
	const maxWrite = 32768
	if downloadCopyBufferSize != maxWrite {
		t.Errorf("downloadCopyBufferSize = %d, want %d", downloadCopyBufferSize, maxWrite)
	}
	writesByRange := make([][]writeRecord, len(ranges))
	for _, call := range dest.Writes() {
		idx := -1
		for i, rg := range ranges {
			if call.off >= rg.start && call.off <= rg.end {
				idx = i
				break
			}
		}
		if idx == -1 {
			t.Fatalf("write at offset %d falls outside every range", call.off)
		}
		writesByRange[idx] = append(writesByRange[idx], call)
	}
	for i, rg := range ranges {
		wantOffset := rg.start
		for _, call := range writesByRange[i] {
			if call.off != wantOffset {
				t.Errorf("range %d: write at offset %d, want %d (strictly increasing, contiguous)", i, call.off, wantOffset)
			}
			if call.n > maxWrite {
				t.Errorf("range %d: write of %d bytes exceeds %d", i, call.n, maxWrite)
			}
			wantOffset += int64(call.n)
		}
		if wantOffset != rg.end+1 {
			t.Errorf("range %d: writes covered up to %d, want %d", i, wantOffset, rg.end+1)
		}
	}
}

// TestS3StreamDownloadSmallObjectStreams covers "Small objects use
// fewer streams": downloading a 1, 2, or 3 byte object must issue as
// many GetObject requests as the object has bytes, each a one-byte
// range, and the destination must hold the exact bytes.
func TestS3StreamDownloadSmallObjectStreams(t *testing.T) {
	const etag = `"etag-1"`
	for _, size := range []int64{1, 2, 3} {
		t.Run(fmt.Sprintf("%d byte object", size), func(t *testing.T) {
			data := bigPayload(int(size))
			fake := newStreamDownloadFake(t)
			fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
			fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
				start, _, _ := parseRequestRange(r.Header.Get("Range"))
				writeRangedResponse(w, data, start, end, size, -1)
			}
			repo := newStreamDownloadTestClient(t, fake)

			dest := newRecordingWriterAt(size)
			if err := repo.Download(context.Background(), "test-key", dest); err != nil {
				t.Fatalf("Download: %v", err)
			}
			if !bytes.Equal(dest.Bytes(), data) {
				t.Error("destination bytes do not match the source object")
			}
			gets := fake.getRequests()
			if got := int64(len(gets)); got != size {
				t.Errorf("got %d GetObject requests, want %d", got, size)
			}
			for _, g := range gets {
				start, end, ok := parseRequestRange(g.rangeHeader)
				if !ok || end != start {
					t.Errorf("range %q is not exactly one byte", g.rangeHeader)
				}
			}
		})
	}
}

// TestS3StreamDownloadMissingObjectIsPermanent covers "Missing raw
// object": a download of a nonexistent object must return an error
// matching ErrPermanent from HeadObject, make no GetObject request,
// and write no destination bytes.
func TestS3StreamDownloadMissingObjectIsPermanent(t *testing.T) {
	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
	}
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		t.Fatal("unexpected GetObject request")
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
	if got := fake.headCount(); got != 1 {
		t.Errorf("got %d HeadObject requests, want exactly 1", got)
	}
	if got := len(fake.getRequests()); got != 0 {
		t.Errorf("got %d GetObject requests, want 0", got)
	}
	if got := len(dest.Writes()); got != 0 {
		t.Errorf("destination received %d writes, want 0", got)
	}
}

// TestS3StreamDownloadResumesFromOffset covers "Fourth body attempt
// succeeds": one stream's body may fail after delivering some bytes,
// its next two resumed bodies may fail before delivering any byte,
// and its fourth attempt still completes the download with exact
// output bytes, every resumed request for that stream carrying
// Range: bytes=N-E and the HeadObject ETag in If-Match, that stream
// making no fifth attempt, and the other streams making exactly one
// request each.
func TestS3StreamDownloadResumesFromOffset(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1 // 1332
	const splitAt = 400

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if end != targetEnd {
			writeRangedResponse(w, data, start, end, size, -1)
			return
		}
		switch attempt {
		case 1:
			writeRangedResponse(w, data, start, end, size, splitAt)
		case 2, 3:
			writeRangedResponse(w, data, start, end, size, 0)
		case 4:
			writeRangedResponse(w, data, start, end, size, -1)
		default:
			t.Fatalf("unexpected attempt %d for the target stream", attempt)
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

	var targetRequests []s3Request
	counts := map[int64]int{}
	for _, g := range fake.getRequests() {
		_, end, _ := parseRequestRange(g.rangeHeader)
		counts[end]++
		if end == targetEnd {
			targetRequests = append(targetRequests, g)
		}
	}
	if len(targetRequests) != 4 {
		t.Errorf("target stream made %d requests, want exactly 4 (no fifth attempt)", len(targetRequests))
	}
	for end, n := range counts {
		if end == targetEnd {
			continue
		}
		if n != 1 {
			t.Errorf("stream ending at %d made %d requests, want exactly 1", end, n)
		}
	}
	for i, g := range targetRequests {
		if i == 0 {
			continue
		}
		if want := fmt.Sprintf("bytes=%d-%d", splitAt, targetEnd); g.rangeHeader != want {
			t.Errorf("resumed request %d Range = %q, want %q", i+1, g.rangeHeader, want)
		}
		if g.ifMatch != etag {
			t.Errorf("resumed request %d If-Match = %q, want %q", i+1, g.ifMatch, etag)
		}
	}
}

// TestS3StreamDownloadProgressResetsAttemptBudget covers "Progress
// resets the attempt budget": six consecutive attempts of one stream
// that each deliver at least one new byte before failing, followed by
// a seventh that completes its range, must succeed with exact output
// bytes, each resumed request starting at that stream's first
// unwritten offset.
func TestS3StreamDownloadProgressResetsAttemptBudget(t *testing.T) {
	const chunk = 100
	const streamLen = 7 * chunk
	const size = rawDownloadStreams * streamLen
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = streamLen - 1 // 699

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if end != targetEnd {
			writeRangedResponse(w, data, start, end, size, -1)
			return
		}
		if attempt > 7 {
			t.Fatalf("unexpected attempt %d for the target stream", attempt)
		}
		if attempt == 7 {
			writeRangedResponse(w, data, start, end, size, -1)
			return
		}
		writeRangedResponse(w, data, start, end, size, chunk)
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}

	var targetRequests []s3Request
	for _, g := range fake.getRequests() {
		_, end, _ := parseRequestRange(g.rangeHeader)
		if end == targetEnd {
			targetRequests = append(targetRequests, g)
		}
	}
	if len(targetRequests) != 7 {
		t.Errorf("target stream made %d requests, want exactly 7", len(targetRequests))
	}
	for i, g := range targetRequests {
		wantStart := int64(i) * chunk
		if want := fmt.Sprintf("bytes=%d-%d", wantStart, targetEnd); g.rangeHeader != want {
			t.Errorf("request %d Range = %q, want %q", i+1, g.rangeHeader, want)
		}
	}
}

// TestS3StreamDownloadBudgetIsPerStream covers "Budget is per
// stream": two streams that each have two consecutive no-progress
// attempts, then each complete their own range, must still succeed
// with exact output bytes, since each stream's no-progress budget -
// below the four-attempt exhaustion threshold on its own - is counted
// separately rather than shared.
func TestS3StreamDownloadBudgetIsPerStream(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	_, targetEndA := streamBounds(0, rawDownloadStreams, size)
	_, targetEndB := streamBounds(1, rawDownloadStreams, size)

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if (end == targetEndA || end == targetEndB) && attempt <= 2 {
			writeRangedResponse(w, data, start, end, size, 0)
			return
		}
		if end == targetEndA || end == targetEndB {
			if attempt > 3 {
				t.Fatalf("unexpected attempt %d for stream ending at %d", attempt, end)
			}
		} else if attempt > 1 {
			t.Fatalf("unexpected attempt %d for stream ending at %d", attempt, end)
		}
		writeRangedResponse(w, data, start, end, size, -1)
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(dest.Bytes(), data) {
		t.Error("destination bytes do not match the source object")
	}

	for _, targetEnd := range []int64{targetEndA, targetEndB} {
		n := 0
		for _, g := range fake.getRequests() {
			_, e, _ := parseRequestRange(g.rangeHeader)
			if e == targetEnd {
				n++
			}
		}
		if n != 3 {
			t.Errorf("stream ending at %d made %d requests, want exactly 3 (two no-progress attempts, then completion)", targetEnd, n)
		}
	}
}

// TestS3StreamDownloadBodyRetriesExhausted covers "Body retry
// exhaustion": once four consecutive attempts of one stream deliver
// no new bytes, the download must return an error, that stream must
// make no fifth attempt, and the download must never report success.
func TestS3StreamDownloadBodyRetriesExhausted(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if end != targetEnd {
			writeRangedResponse(w, data, start, end, size, -1)
			return
		}
		if attempt > downloadBodyMaxAttempts {
			t.Fatalf("unexpected attempt %d for the target stream", attempt)
		}
		writeRangedResponse(w, data, start, end, size, 0)
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(size)
	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected an error after exhausting every body attempt")
	}

	targetRequests := 0
	for _, g := range fake.getRequests() {
		_, end, _ := parseRequestRange(g.rangeHeader)
		if end == targetEnd {
			targetRequests++
		}
	}
	if targetRequests != downloadBodyMaxAttempts {
		t.Errorf("target stream made %d requests, want exactly %d", targetRequests, downloadBodyMaxAttempts)
	}
}

// TestS3StreamDownloadShortBodyResumes covers "Short body is
// resumed": a stream's response body that ends with EOF before its
// range is complete must resume from its next unwritten offset, and
// the download must succeed with exact output bytes.
func TestS3StreamDownloadShortBodyResumes(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1
	const splitAt = 600

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if end != targetEnd {
			writeRangedResponse(w, data, start, end, size, -1)
			return
		}
		switch attempt {
		case 1:
			writeRangedResponse(w, data, start, end, size, splitAt)
		case 2:
			writeRangedResponse(w, data, start, end, size, -1)
		default:
			t.Fatalf("unexpected attempt %d for the target stream", attempt)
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
}

// respondPreconditionFailed writes a 412 PreconditionFailed response,
// as S3 does when If-Match no longer matches the object.
func respondPreconditionFailed(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusPreconditionFailed)
	fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold.</Message></Error>`)
}

// TestS3StreamDownloadObjectChangedFails covers "Object changed
// during download": an initial or resumed ranged request that
// receives 412 PreconditionFailed must return an error matching
// ErrPermanent and make no further request on that stream.
func TestS3StreamDownloadObjectChangedFails(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	const splitAt = 400
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1

	t.Run("initial request", func(t *testing.T) {
		fake := newStreamDownloadFake(t)
		fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
		fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
			start, _, _ := parseRequestRange(r.Header.Get("Range"))
			if end != targetEnd {
				writeRangedResponse(w, data, start, end, size, -1)
				return
			}
			if attempt > 1 {
				t.Fatalf("unexpected attempt %d for the target stream", attempt)
			}
			respondPreconditionFailed(w)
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
	})

	t.Run("resumed request", func(t *testing.T) {
		fake := newStreamDownloadFake(t)
		fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
		fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
			start, _, _ := parseRequestRange(r.Header.Get("Range"))
			if end != targetEnd {
				writeRangedResponse(w, data, start, end, size, -1)
				return
			}
			switch attempt {
			case 1:
				writeRangedResponse(w, data, start, end, size, splitAt)
			case 2:
				respondPreconditionFailed(w)
			default:
				t.Fatalf("unexpected attempt %d for the target stream", attempt)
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
		targetRequests := 0
		for _, g := range fake.getRequests() {
			_, end, _ := parseRequestRange(g.rangeHeader)
			if end == targetEnd {
				targetRequests++
			}
		}
		if targetRequests != 2 {
			t.Errorf("target stream made %d requests, want exactly 2 (no further request)", targetRequests)
		}
	})
}

// TestS3StreamDownloadRejectsInvalidResume covers "Invalid resumed
// response": an initial or resumed ranged response that is a 200
// (with or without a matching Content-Range header), or whose
// Content-Range start, end, or total does not match, or HeadObject
// returning no ETag, must return an error, write no bytes from that
// response (no GetObject at all for the missing ETag), and make no
// further request on that stream.
func TestS3StreamDownloadRejectsInvalidResume(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1 // 1332, target stream's range is [0,1332]
	const splitAt = 400

	// invalidResponses covers every shape of invalid response named in
	// the scenario, keyed by a short name for the subtest. Each is
	// sent both as the initial response (never a resumed case) and as
	// a resumed response (after a short first attempt), since the
	// scenario's WHEN applies to either.
	invalidResponses := map[string]func(start, end, total int64, w http.ResponseWriter){
		"200 without Content-Range": func(start, end, total int64, w http.ResponseWriter) {
			w.Header().Set("Content-Length", strconv.FormatInt(total-start, 10))
			w.WriteHeader(http.StatusOK)
			w.Write(data[start:])
		},
		"200 with a matching Content-Range": func(start, end, total int64, w http.ResponseWriter) {
			body := data[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusOK) // not 206, even though Content-Range matches
			w.Write(body)
		},
		"mismatched Content-Range start": func(start, end, total int64, w http.ResponseWriter) {
			writeRangedResponse(w, data, start+1, end, total, -1)
		},
		"mismatched Content-Range end": func(start, end, total int64, w http.ResponseWriter) {
			writeRangedResponse(w, data, start, end-1, total, -1)
		},
		"mismatched Content-Range total": func(start, end, total int64, w http.ResponseWriter) {
			writeRangedResponse(w, data, start, end, 2*total, -1)
		},
	}

	for name, respond := range invalidResponses {
		t.Run(name+"/initial response", func(t *testing.T) {
			fake := newStreamDownloadFake(t)
			fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
			fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
				start, _, _ := parseRequestRange(r.Header.Get("Range"))
				if end != targetEnd {
					writeRangedResponse(w, data, start, end, size, -1)
					return
				}
				if attempt > 1 {
					t.Fatalf("unexpected attempt %d for the target stream", attempt)
				}
				respond(start, end, size, w)
			}
			dest := newRecordingWriterAt(size)
			err := newStreamDownloadTestClient(t, fake).Download(context.Background(), "test-key", dest)
			if err == nil {
				t.Fatal("expected an error")
			}
			targetRequests := 0
			for _, g := range fake.getRequests() {
				_, e, _ := parseRequestRange(g.rangeHeader)
				if e == targetEnd {
					targetRequests++
				}
			}
			if targetRequests != 1 {
				t.Errorf("target stream made %d requests, want exactly 1 (no further request)", targetRequests)
			}
			for _, wr := range dest.Writes() {
				if wr.off <= targetEnd {
					t.Errorf("destination received a write at %d (+%d) from the invalid initial response", wr.off, wr.n)
				}
			}
		})

		t.Run(name+"/resumed response", func(t *testing.T) {
			fake := newStreamDownloadFake(t)
			fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
			fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
				start, _, _ := parseRequestRange(r.Header.Get("Range"))
				if end != targetEnd {
					writeRangedResponse(w, data, start, end, size, -1)
					return
				}
				switch attempt {
				case 1:
					writeRangedResponse(w, data, start, end, size, splitAt)
				case 2:
					respond(start, end, size, w)
				default:
					t.Fatalf("unexpected attempt %d for the target stream", attempt)
				}
			}
			dest := newRecordingWriterAt(size)
			err := newStreamDownloadTestClient(t, fake).Download(context.Background(), "test-key", dest)
			if err == nil {
				t.Fatal("expected an error")
			}
			targetRequests := 0
			for _, g := range fake.getRequests() {
				_, e, _ := parseRequestRange(g.rangeHeader)
				if e == targetEnd {
					targetRequests++
				}
			}
			if targetRequests != 2 {
				t.Errorf("target stream made %d requests, want exactly 2 (no further request)", targetRequests)
			}
			if got := dest.Bytes()[splitAt : targetEnd+1]; !bytes.Equal(got, make([]byte, targetEnd+1-splitAt)) {
				t.Error("destination received bytes from the invalid resumed response")
			}
		})
	}

	t.Run("HeadObject returned no ETag", func(t *testing.T) {
		fake := newStreamDownloadFake(t)
		fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, "") }
		fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
			t.Fatal("unexpected GetObject request")
		}
		repo := newStreamDownloadTestClient(t, fake)
		dest := newRecordingWriterAt(size)
		err := repo.Download(context.Background(), "test-key", dest)
		if err == nil {
			t.Fatal("expected an error")
		}
		if got := len(fake.getRequests()); got != 0 {
			t.Errorf("got %d GetObject requests, want 0 (no GetObject at all for the missing ETag)", got)
		}
	})
}

// boundaryGateDest wraps a recordingWriterAt, closing ready exactly
// once at least want bytes have been written at offsets past
// boundary - for deferring a response until every sibling stream has
// already written its own full range, so any write past boundary that
// arrives afterward cannot be mistaken for a sibling that simply
// hadn't finished yet.
type boundaryGateDest struct {
	inner    *recordingWriterAt
	boundary int64
	want     int64

	mu        sync.Mutex
	beyond    int64
	readyOnce sync.Once
	ready     chan struct{}
}

func (d *boundaryGateDest) WriteAt(p []byte, off int64) (int, error) {
	n, err := d.inner.WriteAt(p, off)
	if off > d.boundary {
		d.mu.Lock()
		d.beyond += int64(n)
		if d.beyond >= d.want {
			d.readyOnce.Do(func() { close(d.ready) })
		}
		d.mu.Unlock()
	}
	return n, err
}

// TestS3StreamDownloadRejectsOverlongBody covers "Body longer than its
// length": a stream's response body that delivers more bytes than its
// requested range must fail the download with an error matching
// ErrPermanent, write nothing past that range - including a write
// that starts past the range end, not only one that straddles it -
// and make no further request on that stream.
func TestS3StreamDownloadRejectsOverlongBody(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1 // 1332, target stream's range is [0,1332]
	const splitAt = 400
	extra := bigPayload(600)
	wantBeyond := int64(size - (targetEnd + 1)) // the other two streams' own ranges

	dest := &boundaryGateDest{inner: newRecordingWriterAt(size), boundary: targetEnd, want: wantBeyond, ready: make(chan struct{})}

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if end != targetEnd {
			writeRangedResponse(w, data, start, end, size, -1)
			return
		}
		switch attempt {
		case 1:
			writeRangedResponse(w, data, start, end, size, splitAt)
		case 2:
			// Respond only once every sibling has written its whole
			// range, so any write past targetEnd observed afterward
			// can only be this stream's own overlong excess.
			select {
			case <-dest.ready:
			case <-time.After(10 * time.Second):
				t.Error("siblings did not finish writing their own ranges")
			}
			// Content-Range correctly reports this stream's own
			// range, satisfying validateRangedResponse, but the
			// actual (also correctly declared) body is longer than
			// that range.
			overlong := append(append([]byte(nil), data[start:end+1]...), extra...)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
			w.Header().Set("Content-Length", strconv.Itoa(len(overlong)))
			w.WriteHeader(http.StatusPartialContent)
			w.Write(overlong)
		default:
			t.Fatalf("unexpected attempt %d for the target stream", attempt)
		}
	}
	repo := newStreamDownloadTestClient(t, fake)

	err := repo.Download(context.Background(), "test-key", dest)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !errors.Is(err, ErrPermanent) {
		t.Errorf("err = %v, want errors.Is(err, ErrPermanent)", err)
	}
	targetRequests := 0
	for _, g := range fake.getRequests() {
		_, end, _ := parseRequestRange(g.rangeHeader)
		if end == targetEnd {
			targetRequests++
		}
	}
	if targetRequests != 2 {
		t.Errorf("target stream made %d requests, want exactly 2 (no further request)", targetRequests)
	}
	if got := dest.inner.Bytes()[:targetEnd+1]; !bytes.Equal(got, data[:targetEnd+1]) {
		t.Error("destination bytes do not match the target range's own length")
	}
	// Check every write's own extent (catches a write that straddles
	// the range end), and separately that the total bytes written at
	// offsets past targetEnd equal exactly the other streams' own
	// ranges - no more - so a write that starts past the range end
	// (into a sibling's range, rather than straddling it) cannot hide
	// behind an otherwise-correct sibling write.
	var beyond int64
	for _, wr := range dest.inner.Writes() {
		writeEnd := wr.off + int64(wr.n) - 1
		if wr.off <= targetEnd && writeEnd > targetEnd {
			t.Errorf("write [%d,%d] extends past the target range end %d", wr.off, writeEnd, targetEnd)
		}
		if wr.off > targetEnd {
			beyond += int64(wr.n)
		}
	}
	if beyond != wantBeyond {
		t.Errorf("bytes written at offsets past the target range end = %d, want exactly %d (the other streams' own ranges)", beyond, wantBeyond)
	}
}

// TestS3StreamDownloadFailureStopsOtherStreams covers "One stream
// failure stops the others": one stream failing permanently while the
// other two are blocked mid-body must cancel the other streams'
// requests, Download must return the first failure only after every
// stream has exited, no stream may issue a resume request after the
// failure, and no destination write may occur after return.
func TestS3StreamDownloadFailureStopsOtherStreams(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1
	blockedWriteStart, _ := streamBounds(1, rawDownloadStreams, size)

	var mu sync.Mutex
	startedCount := 0
	allStarted := make(chan struct{})
	block := make(chan struct{})

	// dest blocks one sibling stream's first WriteAt call itself
	// (not its body read), so the test can prove Download genuinely
	// waits for that stream to finish writing - not just for its
	// network request to be cancelled - before returning, and that
	// no write lands after Download returns.
	dest := &lateWriteDest{inner: newRecordingWriterAt(size), blockOff: blockedWriteStart, entered: make(chan struct{}), release: make(chan struct{})}

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if end == targetEnd {
			if attempt > 1 {
				t.Fatalf("unexpected attempt %d for the target stream", attempt)
			}
			// Only fail once every other stream is confirmed blocked
			// mid-body (allStarted) and the write-blocked stream has
			// actually reached its own blocked WriteAt call (entered)
			// - otherwise cancellation could race ahead of that
			// stream's first Read, pre-empting it before it ever
			// reaches WriteAt.
			select {
			case <-allStarted:
			case <-time.After(10 * time.Second):
				t.Error("target stream was asked to respond before the other streams were blocked mid-body")
			}
			select {
			case <-dest.entered:
			case <-time.After(10 * time.Second):
				t.Error("target stream was asked to respond before the write-blocked stream entered WriteAt")
			}
			respondPreconditionFailed(w)
			return
		}
		if attempt > 1 {
			t.Fatalf("unexpected resume attempt %d for range ending at %d", attempt, end)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(data[start : start+1])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		mu.Lock()
		startedCount++
		if startedCount == rawDownloadStreams-1 {
			close(allStarted)
		}
		mu.Unlock()
		<-block
	}
	repo := newStreamDownloadTestClient(t, fake)
	t.Cleanup(func() { close(block) })

	errCh := make(chan error, 1)
	go func() {
		err := repo.Download(context.Background(), "test-key", dest)
		dest.returned.Store(true)
		errCh <- err
	}()

	select {
	case <-dest.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the blocked sibling write to be entered")
	}
	// Download must not return while this very WriteAt call - made by
	// one of its own goroutines - is still blocked. A correct
	// implementation cannot complete wg.Wait() regardless of how long
	// this waits, so the bound only needs to be generous enough for a
	// buggy one (which would need nothing more than an already-cached
	// local HTTP round trip) to reveal itself within it.
	select {
	case <-errCh:
		t.Fatal("Download returned while a sibling stream's write was still blocked")
	case <-time.After(300 * time.Millisecond):
	}

	close(dest.release)

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected an error")
		}
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("err = %v, want errors.Is(err, ErrPermanent)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Download did not return after the blocked write was released")
	}

	if n := dest.late.Load(); n != 0 {
		t.Errorf("%d destination writes completed after Download returned", n)
	}
	counts := map[int64]int{}
	for _, g := range fake.getRequests() {
		_, end, _ := parseRequestRange(g.rangeHeader)
		counts[end]++
	}
	for end, n := range counts {
		if n != 1 {
			t.Errorf("stream ending at %d made %d requests, want exactly 1 (no resume after the failure)", end, n)
		}
	}
}

// TestS3StreamDownloadCancellationPreservesCause covers "Cancellation
// during a response body": canceling the caller's context while a raw
// S3 response body is being consumed must terminate transfer work and
// return an error matching the caller's own context error.
func TestS3StreamDownloadCancellationPreservesCause(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	const targetEnd = size/rawDownloadStreams - 1
	started := make(chan struct{})
	block := make(chan struct{})

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if end != targetEnd {
			writeRangedResponse(w, data, start, end, size, -1)
			return
		}
		if attempt > 1 {
			t.Fatalf("unexpected attempt %d for the target stream", attempt)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(data[start : start+1])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(started)
		<-block
	}
	repo := newStreamDownloadTestClient(t, fake)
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
		t.Fatal("timed out waiting for the target stream's body to start streaming")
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
// real server: a real net/http client substitutes a canceled
// connection's read error directly with the context's own
// cancellation cause (see bodyEOFSignal's fn closure in
// net/http/transport.go), making a body-read error that fails to
// unwrap to that cause unreproducible over a real socket. This fake
// instead returns exactly such an error from every GetObject stream,
// to prove Download's own top-level join still recovers the cause
// regardless of which stream is first to report it.
type cancelHidingTransport struct {
	total int64
	etag  string

	// allStarted closes once every one of rawDownloadStreams bodies
	// has delivered its first byte, so the test only cancels once all
	// of them are confirmed blocked mid-body - otherwise a stream
	// whose GetObject hasn't even reached RoundTrip yet when the test
	// cancels would see a client-side cancellation before ever
	// issuing a request, undercounting getCalls.
	allStarted  chan struct{}
	mu          sync.Mutex
	startedBody int
	getCalls    int32
}

func (rt *cancelHidingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodHead {
		header := make(http.Header)
		header.Set("Content-Length", strconv.FormatInt(rt.total, 10))
		header.Set("ETag", rt.etag)
		return &http.Response{StatusCode: http.StatusOK, Header: header, Body: http.NoBody, Request: req}, nil
	}
	atomic.AddInt32(&rt.getCalls, 1)
	start, end, ok := parseRequestRange(req.Header.Get("Range"))
	if !ok {
		return nil, fmt.Errorf("missing Range header")
	}
	header := make(http.Header)
	header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, rt.total))
	header.Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	return &http.Response{
		StatusCode: http.StatusPartialContent,
		Header:     header,
		Body:       &cancelHidingBody{ctx: req.Context(), transport: rt},
		Request:    req,
	}, nil
}

func (rt *cancelHidingTransport) bodyStarted() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.startedBody++
	if rt.startedBody == rawDownloadStreams {
		close(rt.allStarted)
	}
}

// cancelHidingBody delivers one byte, then blocks until its context
// is done and returns a plain error unrelated to that cancellation -
// deliberately not wrapping ctx.Err().
type cancelHidingBody struct {
	ctx       context.Context
	transport *cancelHidingTransport
	wroteOne  bool
}

func (b *cancelHidingBody) Read(p []byte) (int, error) {
	if !b.wroteOne {
		b.wroteOne = true
		p[0] = 'x'
		b.transport.bodyStarted()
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
	const size = 4000
	transport := &cancelHidingTransport{total: size, etag: `"etag-1"`, allStarted: make(chan struct{})}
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
	case <-transport.allStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for every stream's body to start streaming")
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
	if got := atomic.LoadInt32(&transport.getCalls); got != rawDownloadStreams {
		t.Errorf("made %d GetObject requests, want exactly %d (no resume after cancellation)", got, rawDownloadStreams)
	}
}

// TestS3StreamDownloadWaitsForDestinationWrites covers "Pending
// writes delay success": if S3 has supplied all bytes but the
// destination's last write is blocked and is subsequently released,
// download success must be reported only after that write returns.
func TestS3StreamDownloadWaitsForDestinationWrites(t *testing.T) {
	const size = rawDownloadStreams // one byte per stream
	const etag = `"etag-1"`
	data := bigPayload(size)

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		writeRangedResponse(w, data, start, end, size, -1)
	}
	repo := newStreamDownloadTestClient(t, fake)

	// blockAt counts across every stream's WriteAt call: with one byte
	// per stream, the rawDownloadStreams-th call is necessarily the
	// very last write of the whole download, so the other streams'
	// single writes have already landed by the time it blocks.
	dest := &blockingWriterAt{inner: newRecordingWriterAt(size), blockAt: rawDownloadStreams, release: make(chan struct{}), entered: make(chan struct{})}

	done := make(chan error, 1)
	go func() {
		done <- repo.Download(context.Background(), "test-key", dest)
	}()

	select {
	case <-dest.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the blocked write to be entered")
	}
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
// resume request, and Download must perform no write after it
// returns - observed with a sibling stream still blocked inside its
// own WriteAt call when the failure happens, not merely inferred from
// "Download only returns after every stream has exited".
func TestS3StreamDownloadStopsOnWriteError(t *testing.T) {
	const size = 4000
	const etag = `"etag-1"`
	data := bigPayload(size)
	blockOff, _ := streamBounds(1, rawDownloadStreams, size)

	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, size, etag) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		start, _, _ := parseRequestRange(r.Header.Get("Range"))
		if attempt > 1 {
			t.Fatalf("unexpected attempt %d for range ending at %d", attempt, end)
		}
		writeRangedResponse(w, data, start, end, size, -1)
	}
	repo := newStreamDownloadTestClient(t, fake)

	// dest fails the stream starting at offset 0 only once the
	// sibling stream starting at blockOff has already entered its own
	// blocked WriteAt call, so the failure is guaranteed to race
	// against a write that is genuinely still in progress, not one
	// that merely hasn't started yet.
	failErr := errors.New("simulated destination failure")
	dest := &lateWriteDest{
		inner: newRecordingWriterAt(size), blockOff: blockOff,
		entered: make(chan struct{}), release: make(chan struct{}),
		failOff: 0, failErr: failErr, writeDone: make(chan struct{}),
	}

	errCh := make(chan error, 1)
	go func() {
		err := repo.Download(context.Background(), "test-key", dest)
		dest.returned.Store(true)
		errCh <- err
	}()

	select {
	case <-dest.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the blocked sibling write to be entered")
	}
	// Download must not return while the sibling's write is still
	// blocked, even though another stream has already failed its own
	// write and triggered cancellation. See
	// TestS3StreamDownloadFailureStopsOtherStreams for why this bound
	// cannot fail a correct implementation.
	select {
	case <-errCh:
		t.Fatal("Download returned while a sibling stream's write was still blocked")
	case <-time.After(300 * time.Millisecond):
	}

	close(dest.release)

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected a destination write failure")
		}
		if !errors.Is(err, failErr) {
			t.Errorf("err = %v, want errors.Is(err, failErr)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Download did not return after the blocked write was released")
	}

	select {
	case <-dest.writeDone:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the released write to complete")
	}
	if n := dest.late.Load(); n != 0 {
		t.Errorf("%d destination writes completed after Download returned", n)
	}

	counts := map[int64]int{}
	for _, g := range fake.getRequests() {
		_, end, _ := parseRequestRange(g.rangeHeader)
		counts[end]++
	}
	for end, n := range counts {
		if n != 1 {
			t.Errorf("stream ending at %d made %d requests, want exactly 1 (no resume after a destination failure)", end, n)
		}
	}
}

// TestS3StreamDownloadEmptyObject covers "Empty raw object":
// downloading an existing zero-byte object must make one HeadObject
// and no GetObject, and succeed with zero destination bytes.
func TestS3StreamDownloadEmptyObject(t *testing.T) {
	fake := newStreamDownloadFake(t)
	fake.head = func(w http.ResponseWriter, r *http.Request) { writeHeadResponse(w, 0, `"etag-1"`) }
	fake.get = func(end int64, attempt int, w http.ResponseWriter, r *http.Request) {
		t.Fatal("unexpected GetObject request")
	}
	repo := newStreamDownloadTestClient(t, fake)

	dest := newRecordingWriterAt(0)
	if err := repo.Download(context.Background(), "test-key", dest); err != nil {
		t.Fatalf("Download of an empty object: %v", err)
	}
	if got := fake.headCount(); got != 1 {
		t.Errorf("got %d HeadObject requests, want exactly 1", got)
	}
	if got := len(fake.getRequests()); got != 0 {
		t.Errorf("got %d GetObject requests, want 0", got)
	}
	if got := len(dest.Writes()); got != 0 {
		t.Errorf("destination received %d writes, want 0", got)
	}
}
