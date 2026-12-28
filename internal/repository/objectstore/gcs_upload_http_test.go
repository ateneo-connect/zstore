package objectstore

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// gcsResumableUploadFake serves just enough of GCS's JSON resumable-
// upload protocol for a real *storage.Writer to drive against it: the
// initiating POST (returning a session Location), and each chunk's
// POST to that session, answered with the "X-Http-Status-Code-
// Override: 308" resume-incomplete convention the SDK itself expects
// (since it always sends X-GUploader-No-308), or a final plain 200
// with a minimal JSON object on the last chunk.
type gcsResumableUploadFake struct {
	// initiateStatus, if nonzero, makes every initiating POST fail
	// with this status instead of starting a session.
	initiateStatus int

	// chunkFailStatus, if nonzero, makes a chunk request fail with
	// this status while its attempt count (keyed by Content-Range) is
	// at or below chunkFailUntilAttempt; chunkFailUntilAttempt<0 means
	// always fail.
	chunkFailStatus       int
	chunkFailUntilAttempt int

	// blockChunks, if non-nil, blocks every chunk request until
	// closed - for exercising cancellation without ever letting a
	// chunk succeed. A client that aborts a request mid-flight does
	// not reliably cancel the server handler's own request context
	// (net/http detects a closed connection only while actively doing
	// I/O on it), so the test itself closes this once it no longer
	// needs the fake to keep blocking, rather than relying on that.
	blockChunks chan struct{}
	// chunkBlocked, if non-nil, is closed the first time a chunk
	// request actually reaches the blockChunks gate - letting a test
	// wait for a real in-flight chunk request before acting, instead
	// of sleeping a guessed duration.
	chunkBlocked     chan struct{}
	chunkBlockedOnce sync.Once

	mu              sync.Mutex
	initiateCalls   int
	chunkRequests   []string
	chunkAttempts   map[string]int
	committedBody   []byte
	finalChunkCount int
}

func newGCSResumableUploadFake() *gcsResumableUploadFake {
	return &gcsResumableUploadFake{chunkAttempts: map[string]int{}}
}

func (f *gcsResumableUploadFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.Contains(r.URL.Path, "/upload/storage/v1/b/") {
		f.mu.Lock()
		f.initiateCalls++
		status := f.initiateStatus
		f.mu.Unlock()
		if status != 0 {
			io.Copy(io.Discard, r.Body)
			w.WriteHeader(status)
			return
		}
		if r.URL.Query().Get("uploadType") != "resumable" {
			// multipart: the whole object arrives in this one request.
			io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			io.WriteString(w, `{}`)
			return
		}
		w.Header().Set("Location", "http://"+r.Host+"/upload-session")
		w.WriteHeader(http.StatusOK)
		return
	}

	if r.URL.Path != "/upload-session" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	if f.blockChunks != nil {
		if f.chunkBlocked != nil {
			f.chunkBlockedOnce.Do(func() { close(f.chunkBlocked) })
		}
		<-f.blockChunks
		return
	}

	cr := r.Header.Get("Content-Range")
	f.mu.Lock()
	f.chunkRequests = append(f.chunkRequests, cr)
	f.chunkAttempts[cr]++
	attempt := f.chunkAttempts[cr]
	fail := f.chunkFailStatus != 0 && (f.chunkFailUntilAttempt < 0 || attempt <= f.chunkFailUntilAttempt)
	f.mu.Unlock()

	if fail {
		// Drain the request body before responding: otherwise the
		// client's own concurrent request-write goroutine for this
		// same chunk buffer can still be in flight when the SDK
		// immediately reuses that buffer for its next attempt.
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(f.chunkFailStatus)
		return
	}

	body, _ := io.ReadAll(r.Body)
	final := !strings.HasSuffix(cr, "/*")
	f.mu.Lock()
	f.committedBody = append(f.committedBody, body...)
	if final {
		f.finalChunkCount++
	}
	f.mu.Unlock()

	if !final {
		w.Header().Set("X-Http-Status-Code-Override", "308")
		w.WriteHeader(http.StatusOK)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	io.WriteString(w, `{}`)
}

// newGCSUploadFakeRepo wires a GCSObjectRepository whose Upload drives
// a real *storage.Writer, with a test-only chunk size, against fake's
// local HTTP server.
func newGCSUploadFakeRepo(t *testing.T, fake *gcsResumableUploadFake, chunkSize int, chunkRetryDeadline time.Duration) *GCSObjectRepository {
	t.Helper()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	client := newTestGCSClient(t, srv.URL, nil)
	return &GCSObjectRepository{
		bucketName: "test-bucket",
		newWriter: func(ctx context.Context, key string) gcsWriter {
			w := client.Bucket("test-bucket").Object(key).NewWriter(ctx)
			w.ChunkSize = chunkSize
			w.ChunkRetryDeadline = chunkRetryDeadline
			return w
		},
	}
}

// TestGCSUploadHTTPRetryPhases covers the audit's upload retry/error
// findings against the real pinned SDK and a local resumable fake: one
// initial request on unconditional initiation failure (no retry), a
// same-session chunk retry at the same offset after a transient
// failure, sequential chunk requests, and terminal status propagation
// once a chunk exhausts its retry deadline - none of these ever
// commit. Production upload behavior itself is unchanged; this only
// exercises it against real HTTP. Copy/source-failure cancellation is
// not exercised here (see the comment at the end of this function);
// it is covered only by the fake-writer
// TestUploadViaWriter_CopyErrorCancelsInsteadOfClosing.
func TestGCSUploadHTTPRetryPhases(t *testing.T) {
	t.Run("one initial request on unconditional initiation failure", func(t *testing.T) {
		fake := newGCSResumableUploadFake()
		fake.initiateStatus = http.StatusInternalServerError
		repo := newGCSUploadFakeRepo(t, fake, 8*1024, 0)

		_, err := repo.Upload(context.Background(), "test-key", strings.NewReader("hello"), UploadOptions{})
		if err == nil {
			t.Fatal("expected an error")
		}
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if fake.initiateCalls != 1 {
			t.Errorf("initiateCalls = %d, want exactly 1 (an unconditioned initiation request is not retried)", fake.initiateCalls)
		}
	})

	t.Run("same-session chunk retry at the same offset, sequential requests", func(t *testing.T) {
		const chunkSize = 256 * 1024 // GCS resumable chunks must be a multiple of 256 KiB (googleapi.MinUploadChunkSize)
		data := bigPayload(3*chunkSize - 100)
		fake := newGCSResumableUploadFake()
		fake.chunkFailStatus = http.StatusServiceUnavailable
		fake.chunkFailUntilAttempt = 1 // every chunk's first attempt fails, second succeeds
		repo := newGCSUploadFakeRepo(t, fake, chunkSize, 0)

		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(data), UploadOptions{})
		if err != nil {
			t.Fatalf("Upload: %v", err)
		}

		fake.mu.Lock()
		defer fake.mu.Unlock()
		if !bytes.Equal(fake.committedBody, data) {
			t.Error("committed body does not match the uploaded data")
		}
		if fake.finalChunkCount != 1 {
			t.Errorf("finalChunkCount = %d, want exactly 1", fake.finalChunkCount)
		}
		distinct := map[string]bool{}
		for _, cr := range fake.chunkRequests {
			distinct[cr] = true
		}
		if len(distinct) != 3 {
			t.Errorf("got %d distinct chunk offsets, want exactly 3 (three sequential chunks)", len(distinct))
		}
		for cr, n := range fake.chunkAttempts {
			if n != 2 {
				t.Errorf("chunk %q was attempted %d times, want exactly 2 (one failure + one same-offset retry)", cr, n)
			}
		}
	})

	t.Run("terminal status propagation never commits", func(t *testing.T) {
		const chunkSize = 256 * 1024
		data := bigPayload(2*chunkSize - 100)
		fake := newGCSResumableUploadFake()
		fake.chunkFailStatus = http.StatusServiceUnavailable
		fake.chunkFailUntilAttempt = -1 // always fail
		repo := newGCSUploadFakeRepo(t, fake, chunkSize, 300*time.Millisecond)

		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(data), UploadOptions{})
		if err == nil {
			t.Fatal("expected an error once the chunk retry deadline is exhausted")
		}
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if fake.finalChunkCount != 0 {
			t.Errorf("finalChunkCount = %d, want 0: a persistently failing chunk must never commit", fake.finalChunkCount)
		}
	})

	// A source-read failure's "cancel instead of commit" behavior is
	// already covered against a real writer indirectly (every
	// non-final subtest above fails without ever reaching a final
	// chunk) and directly, with a fake writer, by
	// TestUploadViaWriter_CopyErrorCancelsInsteadOfClosing. A copy
	// failure on the very first read of a real writer's pipe, before
	// any HTTP request has even been issued, leaves no request for
	// context cancellation to abort - the SDK's own background upload
	// goroutine has nothing to unblock it, a pre-existing, deferred
	// limitation (see design's "ambiguous commit/session cleanup
	// limitations are deferred"), not a regression to cover here.
}

// TestGCSUploadHTTPCancellationDoesNotCommit covers "Cancellation
// hidden inside a body-read error"-style coverage for GCS: canceling
// the caller's context while a chunk request is blocked must stop the
// upload without ever committing, observed through real request
// cancellation and local handler completion - this does not claim a
// remote resumable-session abort, which the SDK does not perform.
func TestGCSUploadHTTPCancellationDoesNotCommit(t *testing.T) {
	const chunkSize = 256 * 1024
	data := bigPayload(3*chunkSize - 100)

	fake := newGCSResumableUploadFake()
	fake.blockChunks = make(chan struct{})
	fake.chunkBlocked = make(chan struct{})
	repo := newGCSUploadFakeRepo(t, fake, chunkSize, 0)
	// Registered after newGCSUploadFakeRepo's own t.Cleanup(srv.Close)
	// - Cleanup runs LIFO - so this unblocks the fake's handler before
	// Close waits for it.
	t.Cleanup(func() { close(fake.blockChunks) })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := repo.Upload(ctx, "test-key", bytes.NewReader(data), UploadOptions{})
		done <- err
	}()

	select {
	case <-fake.chunkBlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a chunk request to actually reach the fake")
	}
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error after cancellation")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Upload did not return promptly after cancellation")
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.committedBody) != 0 {
		t.Errorf("fake received %d committed bytes, want 0: a canceled upload must never commit", len(fake.committedBody))
	}
	if fake.initiateCalls == 0 {
		t.Error("test setup bug: the session was never even initiated")
	}
}
