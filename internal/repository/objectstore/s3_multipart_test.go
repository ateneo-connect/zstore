package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// newTestS3Client builds an *s3.Client whose requests all go to a local
// httptest server instead of real AWS, with no SDK retries, so test
// assertions about "exactly one call" are reliable.
func newTestS3Client(t *testing.T, handler http.Handler) (*s3.Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
		HTTPClient:  &http.Client{Transport: NewUploadGuardedTransport()},
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(srv.URL)
		o.UsePathStyle = true
	})
	return client, srv
}

// bigPayload returns n bytes big enough to force the S3 manager's
// multipart path (n must exceed uploadPartSize, 5 MiB) rather than a
// single PutObject.
func bigPayload(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i % 256)
	}
	return data
}

// multipartHandlerConfig drives fakeMultipartHandler's responses.
type multipartHandlerConfig struct {
	t *testing.T

	mu                sync.Mutex
	createCalls       int
	uploadPartCalls   int
	completeCalls     int
	abortRequests     []abortRequest
	putObjectCalls    int
	failUploadPartNum int // fail this part number (1-indexed); 0 = never fail
	// partRespondedAt records when each non-failing part's response was
	// sent, for tests asserting cleanup starts only after every part
	// request has returned.
	partRespondedAt []time.Time
	// partDelay, if set, is slept before responding to every
	// non-failing UploadPart request, so a test can force those
	// responses to land well after the failing part's.
	partDelay time.Duration

	// onPartFailure, if set, is called synchronously (outside the lock)
	// right before the server responds to the failing part, so a test
	// can deterministically act (e.g. cancel the caller's context)
	// before the manager even sees the failure.
	onPartFailure func()

	// abortStatus/abortCode/abortDelay customize AbortMultipartUpload's
	// response; abortStatus 0 means "respond success (204)".
	abortStatus int
	abortCode   string
	abortDelay  time.Duration
}

type abortRequest struct {
	uploadID   string
	path       string
	receivedAt time.Time
}

const fakeUploadID = "test-upload-id-1"

// fakeMultipartHandler serves just enough of S3's REST-XML multipart
// protocol - CreateMultipartUpload, UploadPart, CompleteMultipartUpload,
// AbortMultipartUpload, and a plain PutObject fallback for payloads
// under one part - for the manager.Uploader to drive a real multipart
// transfer against a local server.
func fakeMultipartHandler(cfg *multipartHandlerConfig) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			cfg.mu.Lock()
			cfg.createCalls++
			cfg.mu.Unlock()
			bucket, key := bucketAndKeyFromPath(r.URL.Path)
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`,
				bucket, key, fakeUploadID)
			return

		case r.Method == http.MethodPut && q.Get("partNumber") != "" && q.Get("uploadId") != "":
			cfg.mu.Lock()
			cfg.uploadPartCalls++
			n := cfg.uploadPartCalls
			fail := cfg.failUploadPartNum != 0 && n == cfg.failUploadPartNum
			delay := cfg.partDelay
			cfg.mu.Unlock()
			io.Copy(io.Discard, r.Body)
			if fail {
				if cfg.onPartFailure != nil {
					cfg.onPartFailure()
				}
				w.WriteHeader(http.StatusInternalServerError)
				fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>simulated part failure</Message></Error>`)
				return
			}
			if delay > 0 {
				time.Sleep(delay)
			}
			w.Header().Set("ETag", `"etag"`)
			w.WriteHeader(http.StatusOK)
			cfg.mu.Lock()
			cfg.partRespondedAt = append(cfg.partRespondedAt, time.Now())
			cfg.mu.Unlock()
			return

		case r.Method == http.MethodPost && q.Get("uploadId") != "":
			cfg.mu.Lock()
			cfg.completeCalls++
			cfg.mu.Unlock()
			io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Location>http://example.com</Location><Bucket>b</Bucket><Key>k</Key><ETag>"final"</ETag></CompleteMultipartUploadResult>`)
			return

		case r.Method == http.MethodDelete && q.Get("uploadId") != "":
			cfg.mu.Lock()
			cfg.abortRequests = append(cfg.abortRequests, abortRequest{
				uploadID:   q.Get("uploadId"),
				path:       r.URL.Path,
				receivedAt: time.Now(),
			})
			status, code, delay := cfg.abortStatus, cfg.abortCode, cfg.abortDelay
			cfg.mu.Unlock()

			if delay > 0 {
				select {
				case <-time.After(delay):
				case <-r.Context().Done():
					return
				}
			}
			if status == 0 {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.WriteHeader(status)
			fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>simulated</Message></Error>`, code)
			return

		case r.Method == http.MethodPut:
			cfg.mu.Lock()
			cfg.putObjectCalls++
			cfg.mu.Unlock()
			io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"etag"`)
			w.WriteHeader(http.StatusOK)
			return

		default:
			cfg.t.Fatalf("fakeMultipartHandler: unhandled request %s %s", r.Method, r.URL.String())
		}
	}
}

// bucketAndKeyFromPath extracts (bucket, key) from a path-style S3
// request path "/bucket/key...", for echoing them back in XML
// responses that require it (the SDK does not validate these values).
func bucketAndKeyFromPath(path string) (string, string) {
	trimmed := strings.TrimPrefix(path, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) < 2 {
		return parts[0], ""
	}
	return parts[0], parts[1]
}

// TestS3MultipartFailureAbortsKnownUpload covers "Failed part upload":
// once a part fails after CreateMultipartUpload has returned an
// upload ID, the repository must abort exactly that upload with a
// live cleanup context before returning the original failure.
func TestS3MultipartFailureAbortsKnownUpload(t *testing.T) {
	cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1}
	client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
	repo := NewS3ObjectRepository(client, "test-bucket")

	_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{})
	if err == nil {
		t.Fatal("expected an error from a failing part upload")
	}

	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	if len(cfg.abortRequests) != 1 {
		t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", len(cfg.abortRequests))
	}
	if cfg.abortRequests[0].uploadID != fakeUploadID {
		t.Errorf("abort uploadId = %q, want %q", cfg.abortRequests[0].uploadID, fakeUploadID)
	}
	if wantPath := "/test-bucket/test-key"; cfg.abortRequests[0].path != wantPath {
		t.Errorf("abort request path = %q, want %q (exactly the failed upload's bucket and key)", cfg.abortRequests[0].path, wantPath)
	}
}

// TestS3MultipartAbortSurvivesTransferCancellation covers "Attempt
// cancellation": aborting a multipart upload whose transfer context
// was already canceled must still receive a live, uncanceled context
// for the original upload ID - if abort inherited the already-canceled
// context instead, the request would never even reach the server.
func TestS3MultipartAbortSurvivesTransferCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1, onPartFailure: cancel}
	client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
	repo := NewS3ObjectRepository(client, "test-bucket")

	_, err := repo.Upload(ctx, "test-key", bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{})
	if err == nil {
		t.Fatal("expected an error from a failing part upload")
	}
	if ctx.Err() == nil {
		t.Fatal("test setup bug: ctx was not actually canceled")
	}

	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	if len(cfg.abortRequests) != 1 {
		t.Fatalf("AbortMultipartUpload called %d times, want exactly 1 - the canceled transfer context must not have been used for the abort itself", len(cfg.abortRequests))
	}
	if cfg.abortRequests[0].uploadID != fakeUploadID {
		t.Errorf("abort uploadId = %q, want %q", cfg.abortRequests[0].uploadID, fakeUploadID)
	}
}

// TestS3MultipartAbortBoundsAndReportsCleanupFailure covers "Abort
// deadline or backend error": a stall ends at the cleanup deadline,
// and a non-absence abort failure (AccessDenied) is joined into the
// returned error (errors.Join, so both are errors.Is/As-matchable)
// rather than only logged, while NoSuchUpload counts as already
// cleaned up -
// either way the original transfer error remains what Upload reports.
func TestS3MultipartAbortBoundsAndReportsCleanupFailure(t *testing.T) {
	t.Run("AccessDenied", func(t *testing.T) {
		cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1, abortStatus: http.StatusForbidden, abortCode: "AccessDenied"}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")

		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{})
		if err == nil {
			t.Fatal("expected an error from a failing part upload")
		}
		if !strings.Contains(err.Error(), "simulated part failure") {
			t.Errorf("expected the original transfer error to remain present (joined, not replaced), got: %v", err)
		}
		if !strings.Contains(err.Error(), "AccessDenied") || !strings.Contains(err.Error(), fakeUploadID) {
			t.Errorf("expected the AccessDenied cleanup failure, naming the upload id, to be joined into the returned error, got: %v", err)
		}
		if !errors.Is(err, ErrCleanupFailed) {
			t.Errorf("expected err to carry ErrCleanupFailed, got: %v", err)
		}
		if errors.Is(err, ErrPermanent) {
			t.Errorf("a denied cleanup must not mark the transfer itself permanent, got: %v", err)
		}
		if view := TransferErrorView(err); !strings.Contains(view.Error(), "simulated part failure") || strings.Contains(view.Error(), "AccessDenied") {
			t.Errorf("TransferErrorView should keep only the transfer cause, got: %v", view)
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 1 {
			t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", len(cfg.abortRequests))
		}
	})

	t.Run("NoSuchUpload counts as cleaned up", func(t *testing.T) {
		cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1, abortStatus: http.StatusNotFound, abortCode: "NoSuchUpload"}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")

		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{})
		if err == nil {
			t.Fatal("expected the original part-upload failure")
		}
		if !strings.Contains(err.Error(), "simulated part failure") {
			t.Errorf("expected the original transfer error to remain present, got: %v", err)
		}
		if errors.Is(err, ErrCleanupFailed) {
			t.Errorf("NoSuchUpload must count as cleaned up - no ErrCleanupFailed marker should be manufactured, got: %v", err)
		}
		if errors.Is(err, ErrPermanent) {
			t.Errorf("a plain internal-error part failure must not be classified permanent, got: %v", err)
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 1 {
			t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", len(cfg.abortRequests))
		}
	})

	t.Run("stalled abort ends at the cleanup deadline", func(t *testing.T) {
		orig := multipartAbortTimeout
		multipartAbortTimeout = 50 * time.Millisecond
		t.Cleanup(func() { multipartAbortTimeout = orig })

		cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1, abortDelay: 2 * time.Second}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")

		start := time.Now()
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{})
		elapsed := time.Since(start)

		if err == nil {
			t.Fatal("expected the original part-upload failure")
		}
		if elapsed > time.Second {
			t.Errorf("Upload took %s to return; the stalled abort should have given up near its %s deadline", elapsed, multipartAbortTimeout)
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 1 {
			t.Errorf("AbortMultipartUpload called %d times, want exactly 1 (even though it never got a timely response)", len(cfg.abortRequests))
		}
	})
}

// TestS3MultipartAbortSkipsCompletedAndUnstartedUploads covers "No
// incomplete multipart upload": a successful multipart upload, a
// single-PutObject upload, and a failure that never reached
// CreateMultipartUpload must never trigger AbortMultipartUpload.
func TestS3MultipartAbortSkipsCompletedAndUnstartedUploads(t *testing.T) {
	t.Run("successful multipart upload", func(t *testing.T) {
		cfg := &multipartHandlerConfig{t: t}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")

		if _, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{}); err != nil {
			t.Fatalf("Upload: %v", err)
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 0 {
			t.Errorf("AbortMultipartUpload called for a successful upload: %d calls", len(cfg.abortRequests))
		}
		if cfg.completeCalls != 1 {
			t.Errorf("CompleteMultipartUpload called %d times, want 1", cfg.completeCalls)
		}
	})

	t.Run("single PutObject", func(t *testing.T) {
		cfg := &multipartHandlerConfig{t: t}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")

		if _, err := repo.Upload(context.Background(), "test-key", strings.NewReader("small body"), UploadOptions{}); err != nil {
			t.Fatalf("Upload: %v", err)
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 0 {
			t.Errorf("AbortMultipartUpload called for a single-part upload: %d calls", len(cfg.abortRequests))
		}
		if cfg.putObjectCalls != 1 {
			t.Errorf("PutObject called %d times, want 1", cfg.putObjectCalls)
		}
		if cfg.createCalls != 0 {
			t.Errorf("CreateMultipartUpload called for a small upload: %d calls", cfg.createCalls)
		}
	})

	t.Run("failure before an upload ID exists", func(t *testing.T) {
		// A server that errors CreateMultipartUpload itself never hands
		// back an upload ID, so there is never a multipart transfer to
		// abort.
		handler := func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
				w.WriteHeader(http.StatusInternalServerError)
				fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>simulated</Message></Error>`)
				return
			}
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.String())
		}
		abortCalled := false
		wrapped := func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				abortCalled = true
			}
			handler(w, r)
		}
		client, _ := newTestS3Client(t, http.HandlerFunc(wrapped))
		repo := NewS3ObjectRepository(client, "test-bucket")

		if _, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{}); err == nil {
			t.Fatal("expected an error when CreateMultipartUpload itself fails")
		}
		if abortCalled {
			t.Error("AbortMultipartUpload called despite no upload ID ever existing")
		}
	})
}

// TestS3TransferViewStaysPermanentThroughDeniedAbort covers "Cleanup
// traversal retains transfer siblings" and "Nested cleanup does not
// hide a permanent transfer cause" end to end through a real
// S3ObjectRepository.Upload: a part denied with AccessDenied (making
// the transfer permanent), whose own multipart abort is also denied,
// produces PermanentError{MultipartUploadError{Join(cleanup,
// transfer)}} - TransferErrorView of the classified error, not just
// the classified error itself, must still carry ErrPermanent once the
// cleanup branch is excluded.
func TestS3TransferViewStaysPermanentThroughDeniedAbort(t *testing.T) {
	cfg := &multipartHandlerConfig{t: t, abortStatus: http.StatusForbidden, abortCode: "AccessDenied"}
	base := fakeMultipartHandler(cfg)
	h := func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method == http.MethodPut && q.Get("partNumber") == "1" {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>part denied</Message></Error>`))
			return
		}
		base(w, r)
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(h))
	repo := NewS3ObjectRepository(client, "test-bucket")

	_, err := repo.Upload(context.Background(), "test-key", nonSeekableReader{bytes.NewReader(bigPayload(uploadPartSize*2 + 10))}, UploadOptions{})
	if err == nil {
		t.Fatal("expected failure")
	}
	if !errors.Is(err, ErrCleanupFailed) {
		t.Fatalf("expected a cleanup marker from the denied abort, got: %v", err)
	}
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("expected the classified error itself to carry ErrPermanent, got: %v", err)
	}
	view := TransferErrorView(err)
	if !errors.Is(view, ErrPermanent) {
		t.Errorf("TransferErrorView lost the permanent marker above the filtered cleanup branch: %v", view)
	}
}

// TestS3RangeRequestAndTotalRemainCompatible covers "S3 range header":
// OpenReader must issue an inclusive byte Range for the requested
// offset/length and parse the object's total size out of the
// response's Content-Range header.
func TestS3RangeRequestAndTotalRemainCompatible(t *testing.T) {
	var gotRange string
	body := "the twenty bytes!!!!"
	if len(body) != 20 {
		t.Fatalf("test setup bug: body is %d bytes, want 20", len(body))
	}
	handler := func(w http.ResponseWriter, r *http.Request) {
		gotRange = r.Header.Get("Range")
		w.Header().Set("Content-Range", "bytes 36-55/116")
		w.WriteHeader(http.StatusPartialContent)
		io.WriteString(w, body)
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	repo := NewS3ObjectRepository(client, "test-bucket")

	rc, total, err := repo.OpenReader(context.Background(), "test-key", 36, 20)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	defer rc.Close()

	if gotRange != "bytes=36-55" {
		t.Errorf("GetObject Range header = %q, want %q", gotRange, "bytes=36-55")
	}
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

// TestS3RangeUnknownTotalRemainsUnknown covers "Unknown total":
// OpenReader must return total -1 when S3 supplies no Content-Range
// header, or one whose total cannot be parsed as an int64.
func TestS3RangeUnknownTotalRemainsUnknown(t *testing.T) {
	cases := []struct {
		name         string
		contentRange string // "" means omit the header entirely
	}{
		{"no Content-Range header", ""},
		{"non-numeric total", "bytes 0-9/not-a-number"},
		{"malformed header", "not-a-content-range-header"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			handler := func(w http.ResponseWriter, r *http.Request) {
				if c.contentRange != "" {
					w.Header().Set("Content-Range", c.contentRange)
				}
				w.WriteHeader(http.StatusPartialContent)
				io.WriteString(w, "data")
			}
			client, _ := newTestS3Client(t, http.HandlerFunc(handler))
			repo := NewS3ObjectRepository(client, "test-bucket")

			rc, total, err := repo.OpenReader(context.Background(), "test-key", 0, 4)
			if err != nil {
				t.Fatalf("OpenReader: %v", err)
			}
			defer rc.Close()
			if total != -1 {
				t.Errorf("total = %d, want -1", total)
			}
		})
	}
}

// TestS3RangeTotalParsesWithUnknownStart covers the "Unknown total"
// scenario's complement: a Content-Range header whose total is
// numeric but whose start is not (S3's "bytes */116" form, among
// others) must still yield that total, not -1. contentRangeTotal must
// not require the start to parse the way parseContentRange's own
// resume validation does - a regression at d99bbac routed
// contentRangeTotal through parseContentRange and so made it reject
// headers like this one.
func TestS3RangeTotalParsesWithUnknownStart(t *testing.T) {
	cases := []struct {
		name         string
		contentRange string
		want         int64
	}{
		{"unknown start, S3's own form", "bytes */116", 116},
		{"non-numeric start", "bytes abc-9/116", 116},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			handler := func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Range", c.contentRange)
				w.WriteHeader(http.StatusPartialContent)
				io.WriteString(w, "data")
			}
			client, _ := newTestS3Client(t, http.HandlerFunc(handler))
			repo := NewS3ObjectRepository(client, "test-bucket")

			rc, total, err := repo.OpenReader(context.Background(), "test-key", 0, 4)
			if err != nil {
				t.Fatalf("OpenReader: %v", err)
			}
			defer rc.Close()
			if total != c.want {
				t.Errorf("total = %d, want %d", total, c.want)
			}
		})
	}
}

// concurrencyGateGraceWindow is how long enter holds every call after
// the target count is reached, before releasing any of them: an extra
// worker beyond target - the exact condition these tests exist to
// catch - needs time to also call enter and bump peak before release,
// or it is only sometimes observed (closing the barrier the instant
// the target-th call arrives races an extra worker's own arrival).
const concurrencyGateGraceWindow = 200 * time.Millisecond

// concurrencyGate lets a test server observe the true peak number of
// simultaneously in-flight calls, rather than relying on chance
// request timing: every call blocks in enter until at least target
// calls are in flight together, so a worker pool smaller than target
// is caught deterministically (peak never reaches target) and a pool
// exactly target wide is also caught deterministically (peak reaches
// target but, if the pool is actually that size, never exceeds it).
// Once target is reached, the barrier still holds every call for
// concurrencyGateGraceWindow before opening, so a worker beyond
// target reliably has time to arrive and be counted too. Once the
// barrier opens, every call - including ones that arrive afterward -
// returns from enter immediately.
type concurrencyGate struct {
	mu            sync.Mutex
	current, peak int
	target        int
	openOnce      sync.Once
	ch            chan struct{}
}

func newConcurrencyGate(target int) *concurrencyGate {
	return &concurrencyGate{target: target, ch: make(chan struct{})}
}

func (g *concurrencyGate) enter() {
	g.mu.Lock()
	g.current++
	if g.current > g.peak {
		g.peak = g.current
	}
	reached := g.current >= g.target
	g.mu.Unlock()

	if reached {
		g.openOnce.Do(func() {
			go func() {
				time.Sleep(concurrencyGateGraceWindow)
				close(g.ch)
			}()
		})
	}
	// A worker pool narrower than target would otherwise block every
	// call forever (nothing else would ever arrive to reach target and
	// start the grace window): bound the wait so a too-narrow pool
	// fails the test's peak assertion promptly instead of hanging
	// until the suite's own timeout.
	select {
	case <-g.ch:
	case <-time.After(5 * time.Second):
	}
}

func (g *concurrencyGate) leave() {
	g.mu.Lock()
	g.current--
	g.mu.Unlock()
}

func (g *concurrencyGate) peakInFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peak
}

// TestS3UploadRetainsMultipartTuningAndSuccessPath covers "Multipart
// settings": an S3 upload must use part size 5242880 and concurrency
// 3 - observed as the true peak number of simultaneously in-flight
// UploadPart calls reaching 3 and never exceeding it, not just the
// tuning constant - and a successful multipart transfer must still
// return the "<bucket>/<key>" result, the same path a failed one
// would instead hand off to abortFailedMultipart.
func TestS3UploadRetainsMultipartTuningAndSuccessPath(t *testing.T) {
	if uploadPartSize != 5242880 {
		t.Errorf("uploadPartSize = %d, want 5242880", uploadPartSize)
	}
	if uploadConcurrency != 3 {
		t.Errorf("uploadConcurrency = %d, want 3", uploadConcurrency)
	}

	var partSizes []int64
	var mu sync.Mutex
	gate := newConcurrencyGate(uploadConcurrency)
	cfg := &multipartHandlerConfig{t: t}
	base := fakeMultipartHandler(cfg)
	handler := func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") != "" {
			mu.Lock()
			partSizes = append(partSizes, r.ContentLength)
			mu.Unlock()
			gate.enter()
			defer gate.leave()
		}
		base(w, r)
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	repo := NewS3ObjectRepository(client, "test-bucket")

	const total = 4 * uploadPartSize // 20 MiB: 4 parts, forcing all 3 workers busy at once
	result, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(total)), UploadOptions{})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if result != "test-bucket/test-key" {
		t.Errorf("result = %q, want %q", result, "test-bucket/test-key")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(partSizes) != 4 {
		t.Fatalf("uploaded %d parts, want 4", len(partSizes))
	}
	for _, size := range partSizes {
		if size != uploadPartSize {
			t.Errorf("unexpected part size %d, want %d", size, uploadPartSize)
		}
	}
	if peak := gate.peakInFlight(); peak != uploadConcurrency {
		t.Errorf("peak simultaneously in-flight UploadPart calls = %d, want exactly %d", peak, uploadConcurrency)
	}
}

// nonSeekableReader wraps an io.Reader, hiding any Seek method it might
// otherwise have - so a test can exercise transfermanager's non-seekable
// read path against the same bytes a seekable *bytes.Reader would use.
type nonSeekableReader struct{ io.Reader }

// decodeAWSChunkedBody returns body's actual payload bytes, decoding
// the "aws-chunked" wire framing (chunk-size[;chunk-signature=...]\r\n
// <data>\r\n..., ending in a zero-size chunk and optional trailer
// headers) if contentEncoding indicates it was used, or body
// unchanged otherwise. The SDK uses this framing for a streamed,
// trailer-signed body; this test's fixed in-memory fakes have not been
// observed to trigger it, but decode it if some future SDK version or
// configuration does, rather than silently comparing framed bytes
// against the unframed payload.
func decodeAWSChunkedBody(contentEncoding string, body []byte) []byte {
	if !strings.Contains(contentEncoding, "aws-chunked") {
		return body
	}
	var out []byte
	for len(body) > 0 {
		nl := bytes.IndexByte(body, '\n')
		if nl < 0 {
			break
		}
		header := bytes.TrimRight(body[:nl], "\r")
		sizeHex := header
		if i := bytes.IndexByte(header, ';'); i >= 0 {
			sizeHex = header[:i]
		}
		size, err := strconv.ParseInt(string(sizeHex), 16, 64)
		if err != nil {
			break
		}
		body = body[nl+1:]
		if size == 0 {
			break
		}
		if int64(len(body)) < size {
			break
		}
		out = append(out, body[:size]...)
		body = body[size:]
		if len(body) >= 2 && body[0] == '\r' && body[1] == '\n' {
			body = body[2:]
		}
	}
	return out
}

// TestS3TransferUploadThresholdBoundary covers "Upload threshold
// boundary": a body of fewer than uploadPartSize bytes must use a
// single PutObject, while exactly uploadPartSize bytes or more must use
// multipart upload - for both seekable and non-seekable bodies - with
// the exact payload bytes (not just a correct byte count) uploaded in
// all cases, reassembling multipart parts by their actual part number
// since concurrency 3 lets them reach the server in any order.
func TestS3TransferUploadThresholdBoundary(t *testing.T) {
	cases := []struct {
		name          string
		size          int
		wantMultipart bool
	}{
		{"below threshold", uploadPartSize - 1024, false},
		{"exactly at threshold", uploadPartSize, true},
		{"above threshold", uploadPartSize + 1024, true},
	}
	for _, c := range cases {
		for _, seekable := range []bool{true, false} {
			name := c.name
			if seekable {
				name += "/seekable"
			} else {
				name += "/non-seekable"
			}
			t.Run(name, func(t *testing.T) {
				var bodyMu sync.Mutex
				partBodies := map[int][]byte{}
				var singlePutBody []byte

				cfg := &multipartHandlerConfig{t: t}
				base := fakeMultipartHandler(cfg)
				handler := func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPut {
						raw, _ := io.ReadAll(r.Body)
						decoded := decodeAWSChunkedBody(r.Header.Get("Content-Encoding"), raw)
						r.Body = io.NopCloser(bytes.NewReader(raw))

						q := r.URL.Query()
						bodyMu.Lock()
						if pn := q.Get("partNumber"); pn != "" && q.Get("uploadId") != "" {
							n, err := strconv.Atoi(pn)
							if err != nil {
								t.Errorf("unparseable partNumber %q", pn)
							} else {
								partBodies[n] = append([]byte(nil), decoded...)
							}
						} else if q.Get("uploadId") == "" && !q.Has("uploads") {
							singlePutBody = append([]byte(nil), decoded...)
						}
						bodyMu.Unlock()
					}
					base(w, r)
				}
				client, _ := newTestS3Client(t, http.HandlerFunc(handler))
				repo := NewS3ObjectRepository(client, "test-bucket")

				payload := bigPayload(c.size)
				var body io.Reader = bytes.NewReader(payload)
				if !seekable {
					body = nonSeekableReader{bytes.NewReader(payload)}
				}

				result, err := repo.Upload(context.Background(), "test-key", body, UploadOptions{})
				if err != nil {
					t.Fatalf("Upload: %v", err)
				}
				if result != "test-bucket/test-key" {
					t.Errorf("result = %q, want %q", result, "test-bucket/test-key")
				}

				cfg.mu.Lock()
				gotMultipart := cfg.createCalls > 0
				completeCalls := cfg.completeCalls
				putObjectCalls := cfg.putObjectCalls
				cfg.mu.Unlock()
				if gotMultipart != c.wantMultipart {
					t.Errorf("createCalls = %d, putObjectCalls = %d: multipart = %v, want %v", cfg.createCalls, cfg.putObjectCalls, gotMultipart, c.wantMultipart)
				}

				bodyMu.Lock()
				defer bodyMu.Unlock()
				var got []byte
				if c.wantMultipart {
					if completeCalls != 1 {
						t.Errorf("completeCalls = %d, want 1", completeCalls)
					}
					if putObjectCalls != 0 {
						t.Errorf("putObjectCalls = %d, want 0 for a multipart upload", putObjectCalls)
					}
					for n := 1; n <= len(partBodies); n++ {
						b, ok := partBodies[n]
						if !ok {
							t.Fatalf("missing part number %d among %d captured parts", n, len(partBodies))
						}
						got = append(got, b...)
					}
				} else {
					if putObjectCalls != 1 {
						t.Errorf("putObjectCalls = %d, want 1", putObjectCalls)
					}
					got = singlePutBody
				}
				if !bytes.Equal(got, payload) {
					t.Errorf("uploaded content (%d bytes) does not match the original payload (%d bytes)", len(got), len(payload))
				}
			})
		}
	}
}

// TestS3TransferAbortIsSingleAndAfterWorkers covers "SDK abort is not
// repeated by the repository": cleanup must start only after every
// part request has returned, perform exactly one abort operation, and
// the repository must never start a second one after transfermanager's
// own call returns.
func TestS3TransferAbortIsSingleAndAfterWorkers(t *testing.T) {
	cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1, partDelay: 100 * time.Millisecond}
	client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
	repo := NewS3ObjectRepository(client, "test-bucket")

	// 3 parts: part 1 fails immediately, parts 2 and 3 each take
	// partDelay to respond - so if abort ran before every worker
	// returned, it would arrive before those delayed responses.
	_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(bigPayload(uploadPartSize*2+1024)), UploadOptions{})
	if err == nil {
		t.Fatal("expected an error from a failing part upload")
	}

	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	if len(cfg.abortRequests) != 1 {
		t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", len(cfg.abortRequests))
	}
	abortAt := cfg.abortRequests[0].receivedAt
	for i, respondedAt := range cfg.partRespondedAt {
		if abortAt.Before(respondedAt) {
			t.Errorf("abort received at %s, before part response %d sent at %s: cleanup must start only after every part worker returns", abortAt, i, respondedAt)
		}
	}
}
