package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
)

// scaledTransfer composes the real transfermanager constructor with
// test-only scaled tuning (base part size, multipart threshold equal to
// it, and max parts), for a repository test that needs the actual SDK's
// arithmetic against tiny real parts instead of the production 5 MiB/3/
// 10000 settings. Concurrency is left at the production value: these
// tests are about sizing, not concurrency.
func scaledTransfer(partSize, maxParts int64) func(ctx context.Context, client transfermanager.S3APIClient, input *transfermanager.UploadObjectInput) (*transfermanager.UploadObjectOutput, error) {
	return func(ctx context.Context, client transfermanager.S3APIClient, input *transfermanager.UploadObjectInput) (*transfermanager.UploadObjectOutput, error) {
		tm := transfermanager.New(client, func(o *transfermanager.Options) {
			o.PartSizeBytes = partSize
			o.Concurrency = uploadConcurrency
			o.MultipartUploadThreshold = partSize
			o.MaxUploadParts = maxParts
		})
		return tm.UploadObject(ctx, input)
	}
}

// TestS3UploadForwardsContentLength covers "Known size survives a
// non-seekable reader" and "Empty and unknown are distinct inputs":
// options.Size, whatever its value - including far more bytes than
// this process could hold - must reach UploadObjectInput.ContentLength
// unchanged, with the caller's exact reader forwarded as Body, and
// without ever starting a transfer for a negative size. runTransfer
// captures the input without constructing any real SDK buffer, so the
// former-ceiling and 1 TiB cases cost nothing beyond this assertion.
func TestS3UploadForwardsContentLength(t *testing.T) {
	formerCeiling := int64(52428800000)
	oneTiB := int64(1) << 40
	zero := int64(0)

	cases := []struct {
		name string
		size *int64
	}{
		{"nil (unknown)", nil},
		{"zero (known empty)", &zero},
		{"former ceiling", &formerCeiling},
		{"1 TiB", &oneTiB},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			client, _ := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Fatalf("unexpected backend request: %s %s", r.Method, r.URL)
			}))
			repo := NewS3ObjectRepository(client, "test-bucket")

			var gotCtx context.Context
			var gotClient transfermanager.S3APIClient
			var gotInput *transfermanager.UploadObjectInput
			repo.runTransfer = func(ctx context.Context, client transfermanager.S3APIClient, input *transfermanager.UploadObjectInput) (*transfermanager.UploadObjectOutput, error) {
				gotCtx, gotClient, gotInput = ctx, client, input
				return &transfermanager.UploadObjectOutput{}, nil
			}

			body := strings.NewReader("hello")
			_, err := repo.Upload(context.Background(), "test-key", body, UploadOptions{Size: c.size})
			if err != nil {
				t.Fatalf("Upload: %v", err)
			}
			if gotCtx == nil || gotClient == nil || gotInput == nil {
				t.Fatal("runTransfer was never called")
			}
			if gotInput.Body != io.Reader(body) {
				t.Error("UploadObjectInput.Body is not the caller's exact reader")
			}
			if aws.ToString(gotInput.Bucket) != "test-bucket" || aws.ToString(gotInput.Key) != "test-key" {
				t.Errorf("Bucket/Key = %q/%q, want test-bucket/test-key", aws.ToString(gotInput.Bucket), aws.ToString(gotInput.Key))
			}
			if (gotInput.ContentLength == nil) != (c.size == nil) {
				t.Fatalf("ContentLength presence = %v, want %v", gotInput.ContentLength != nil, c.size != nil)
			}
			if c.size != nil && *gotInput.ContentLength != *c.size {
				t.Errorf("ContentLength = %d, want %d", *gotInput.ContentLength, *c.size)
			}
		})
	}

	t.Run("negative size never constructs a transfer", func(t *testing.T) {
		client, _ := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Fatalf("unexpected backend request for a negative size: %s %s", r.Method, r.URL)
		}))
		repo := NewS3ObjectRepository(client, "test-bucket")
		called := false
		repo.runTransfer = func(ctx context.Context, client transfermanager.S3APIClient, input *transfermanager.UploadObjectInput) (*transfermanager.UploadObjectOutput, error) {
			called = true
			return nil, nil
		}

		negative := int64(-1)
		_, err := repo.Upload(context.Background(), "test-key", strings.NewReader("x"), UploadOptions{Size: &negative})
		if !errors.Is(err, ErrPermanent) {
			t.Errorf("expected ErrPermanent, got %v", err)
		}
		if called {
			t.Error("a negative size must never reach transfer construction")
		}
	})

	t.Run("fixed production tuning", func(t *testing.T) {
		if uploadPartSize != 5242880 {
			t.Errorf("uploadPartSize = %d, want 5242880", uploadPartSize)
		}
		if uploadConcurrency != 3 {
			t.Errorf("uploadConcurrency = %d, want 3", uploadConcurrency)
		}
		if uploadMultipartThreshold != 5242880 {
			t.Errorf("uploadMultipartThreshold = %d, want 5242880", uploadMultipartThreshold)
		}
		if uploadMaxParts != 10000 {
			t.Errorf("uploadMaxParts = %d, want 10000", uploadMaxParts)
		}
	})
}

// tmPartSize replicates transfermanager's own documented part-size rule
// (design decision 4): base B unless the base part count would reach or
// exceed max M, in which case P = floor(N/M)+1. This is an independent
// integer oracle, not a call into production code or the SDK, so
// checking it against the design's worked table is not a tautology.
func tmPartSize(n, base, max int64) int64 {
	if n/base < max {
		return base
	}
	return n/max + 1
}

// TestS3SizedUploadPartSizingBoundary covers "Former part-count
// ceiling", "Large raw and framed shard lengths" and part of "Seekable
// and progress-wrapped inputs": production-scale metadata is checked
// with integer-only arithmetic against an independent oracle (never
// materializing that many bytes or invoking a production-sized SDK
// buffer), and tiny real lengths are driven through the actual SDK
// against a fake S3 client with test-only base/threshold=8 bytes and a
// 4-part maximum, for both seekable and non-seekable bodies.
func TestS3SizedUploadPartSizingBoundary(t *testing.T) {
	t.Run("production metadata vectors (captured production options)", func(t *testing.T) {
		// Capture the exact transfermanager.Options doTransfer itself
		// configures for every production call - PartSizeBytes,
		// MultipartUploadThreshold, Concurrency, MaxUploadParts,
		// FailTimeout and the live client's checksum policy - rather
		// than re-asserting the package constants in parallel, which
		// would not notice doTransfer itself drifting from them (see
		// productionTransferOptions).
		client, _ := newTestS3Client(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Fatalf("unexpected backend request: %s %s", r.Method, r.URL)
		}))
		repo := NewS3ObjectRepository(client, "test-bucket")

		var opts transfermanager.Options
		repo.productionTransferOptions(&opts)

		if opts.PartSizeBytes != 5242880 {
			t.Errorf("PartSizeBytes = %d, want 5242880", opts.PartSizeBytes)
		}
		if opts.MultipartUploadThreshold != 5242880 {
			t.Errorf("MultipartUploadThreshold = %d, want 5242880", opts.MultipartUploadThreshold)
		}
		if opts.Concurrency != 3 {
			t.Errorf("Concurrency = %d, want 3", opts.Concurrency)
		}
		if opts.MaxUploadParts != 10000 {
			t.Errorf("MaxUploadParts = %d, want 10000", opts.MaxUploadParts)
		}
		if opts.FailTimeout != multipartAbortTimeout {
			t.Errorf("FailTimeout = %s, want %s", opts.FailTimeout, multipartAbortTimeout)
		}
		if opts.RequestChecksumCalculation != client.Options().RequestChecksumCalculation {
			t.Errorf("RequestChecksumCalculation = %v, want %v (the live client's own policy)", opts.RequestChecksumCalculation, client.Options().RequestChecksumCalculation)
		}

		base, max := opts.PartSizeBytes, opts.MaxUploadParts
		cases := []struct {
			n    int64
			want int64
		}{
			{52428800000 - 1, 5242880},
			{52428800000, 5242881},
			{52428800000 + 1, 5242881},
			{52428810000, 5242882},
			{1099511627776, 109951163}, // 1 TiB raw object
			{274878955556, 27487896},   // 1 TiB, 4+2, 1 MiB framed shard
		}
		for _, c := range cases {
			got := tmPartSize(c.n, base, max)
			if got != c.want {
				t.Errorf("tmPartSize(%d) = %d, want %d", c.n, got, c.want)
			}
			parts := c.n / got
			if c.n%got != 0 {
				parts++
			}
			if parts > max {
				t.Errorf("N=%d with P=%d needs %d parts, want at most %d", c.n, got, parts, max)
			}
		}
	})

	t.Run("actual SDK arithmetic with scaled test-only settings", func(t *testing.T) {
		const base, max = int64(8), int64(4)
		for _, n := range []int64{0, 7, 8, 31, 32, 33, 36} {
			n := n
			for _, seekable := range []bool{true, false} {
				name := fmt.Sprintf("n=%d", n)
				if seekable {
					name += "/seekable"
				} else {
					name += "/non-seekable"
				}
				t.Run(name, func(t *testing.T) {
					var mu sync.Mutex
					partSizesByNum := map[int]int64{}
					var singlePutSize int64 = -1

					cfg := &multipartHandlerConfig{t: t}
					baseHandler := fakeMultipartHandler(cfg)
					handler := func(w http.ResponseWriter, r *http.Request) {
						if r.Method == http.MethodPut {
							q := r.URL.Query()
							mu.Lock()
							if pn := q.Get("partNumber"); pn != "" && q.Get("uploadId") != "" {
								if num, err := strconv.Atoi(pn); err == nil {
									partSizesByNum[num] = r.ContentLength
								}
							} else if q.Get("uploadId") == "" && !q.Has("uploads") {
								singlePutSize = r.ContentLength
							}
							mu.Unlock()
						}
						baseHandler(w, r)
					}
					client, _ := newTestS3Client(t, http.HandlerFunc(handler))
					repo := NewS3ObjectRepository(client, "test-bucket")
					repo.runTransfer = scaledTransfer(base, max)

					payload := bigPayload(int(n))
					var body io.Reader = bytes.NewReader(payload)
					if !seekable {
						body = nonSeekableReader{bytes.NewReader(payload)}
					}
					size := n

					_, err := repo.Upload(context.Background(), "test-key", body, UploadOptions{Size: &size})
					if err != nil {
						t.Fatalf("Upload: %v", err)
					}

					mu.Lock()
					defer mu.Unlock()
					if n < base {
						if singlePutSize != n {
							t.Errorf("single PUT content-length = %d, want %d", singlePutSize, n)
						}
						if len(partSizesByNum) != 0 {
							t.Errorf("expected no multipart parts for n=%d, got %d", n, len(partSizesByNum))
						}
						return
					}

					wantP := tmPartSize(n, base, max)
					wantParts := n / wantP
					if n%wantP != 0 {
						wantParts++
					}
					if int64(len(partSizesByNum)) != wantParts {
						t.Fatalf("observed %d parts, want %d (part size %d)", len(partSizesByNum), wantParts, wantP)
					}
					for num := 1; num <= len(partSizesByNum); num++ {
						got, ok := partSizesByNum[num]
						if !ok {
							t.Fatalf("missing part number %d among %d captured parts", num, len(partSizesByNum))
						}
						want := wantP
						if int64(num) == wantParts {
							want = n - wantP*(wantParts-1)
						}
						if got != want {
							t.Errorf("part %d content-length = %d, want %d", num, got, want)
						}
					}
				})
			}
		}

		t.Run("seekable current offset is measured from the cursor, not from zero", func(t *testing.T) {
			// A 42-byte buffer with the cursor already advanced 10
			// bytes in: SeekerLen must report the 32 remaining bytes,
			// not the buffer's full length, and upload only those.
			const prefix, n = 10, 32
			full := bigPayload(prefix + n)
			reader := bytes.NewReader(full)
			if _, err := reader.Seek(prefix, io.SeekStart); err != nil {
				t.Fatalf("Seek: %v", err)
			}

			var mu sync.Mutex
			partSizesByNum := map[int]int64{}
			partBodies := map[int][]byte{}
			cfg := &multipartHandlerConfig{t: t}
			baseHandler := fakeMultipartHandler(cfg)
			handler := func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					q := r.URL.Query()
					if pn := q.Get("partNumber"); pn != "" && q.Get("uploadId") != "" {
						raw, _ := io.ReadAll(r.Body)
						r.Body = io.NopCloser(bytes.NewReader(raw))
						if num, err := strconv.Atoi(pn); err == nil {
							mu.Lock()
							partSizesByNum[num] = r.ContentLength
							partBodies[num] = append([]byte(nil), raw...)
							mu.Unlock()
						}
					}
				}
				baseHandler(w, r)
			}
			client, _ := newTestS3Client(t, http.HandlerFunc(handler))
			repo := NewS3ObjectRepository(client, "test-bucket")
			repo.runTransfer = scaledTransfer(base, max)

			if _, err := repo.Upload(context.Background(), "test-key", reader, UploadOptions{}); err != nil {
				t.Fatalf("Upload: %v", err)
			}

			mu.Lock()
			defer mu.Unlock()
			wantP := tmPartSize(n, base, max)
			var gotTotal int64
			var got []byte
			for num := 1; num <= len(partBodies); num++ {
				gotTotal += partSizesByNum[num]
				got = append(got, partBodies[num]...)
			}
			if gotTotal != n {
				t.Errorf("total uploaded bytes = %d, want %d (the remaining bytes past the cursor, not the full %d-byte buffer)", gotTotal, n, prefix+n)
			}
			if !bytes.Equal(got, full[prefix:]) {
				t.Error("uploaded content does not match the bytes past the seeked cursor")
			}
			if partSizesByNum[1] != wantP {
				t.Errorf("first part size = %d, want %d", partSizesByNum[1], wantP)
			}
		})
	})
}

// TestS3SizedUploadEmptyBody covers "Empty and unknown are distinct
// inputs" through a real (unscaled) production transfer: an explicit
// known size of zero must take a single, successful empty PutObject,
// never a multipart create.
func TestS3SizedUploadEmptyBody(t *testing.T) {
	cfg := &multipartHandlerConfig{t: t}
	client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
	repo := NewS3ObjectRepository(client, "test-bucket")

	zero := int64(0)
	result, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(nil), UploadOptions{Size: &zero})
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if result != "test-bucket/test-key" {
		t.Errorf("result = %q, want %q", result, "test-bucket/test-key")
	}

	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	if cfg.putObjectCalls != 1 {
		t.Errorf("putObjectCalls = %d, want 1 for an explicit empty body", cfg.putObjectCalls)
	}
	if cfg.createCalls != 0 {
		t.Errorf("createCalls = %d, want 0 for an empty body", cfg.createCalls)
	}
}

// TestS3SizedUploadPreservesFailureCleanup covers "Sized transfer fails
// or is canceled": a known-length multipart upload that fails keeps the
// same independent, single-abort, cause-preserving cleanup contract
// proven elsewhere for unknown-length uploads (see
// TestS3MultipartFailureAbortsKnownUpload and
// TestS3MultipartAbortBoundsAndReportsCleanupFailure), including the
// repository's real abort adapter - runTransfer only substitutes scaled
// tuning, never the adapter Upload itself constructs and passes through
// it.
func TestS3SizedUploadPreservesFailureCleanup(t *testing.T) {
	const size = int64(32)

	t.Run("caller cancellation on a non-seekable sized body uses a detached cleanup context", func(t *testing.T) {
		// A barrier, not a sleep: the handler signals partReceived the
		// moment the first part's request reaches it, and then holds
		// that request open (via release) until the test has already
		// canceled ctx - so the cancellation is what actually fails the
		// transfer, not a server-side error.
		partReceived := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once

		cfg := &multipartHandlerConfig{t: t}
		baseHandler := fakeMultipartHandler(cfg)
		handler := func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "1" {
				once.Do(func() { close(partReceived) })
				<-release
			}
			baseHandler(w, r)
		}
		client, _ := newTestS3Client(t, http.HandlerFunc(handler))
		repo := NewS3ObjectRepository(client, "test-bucket")
		repo.runTransfer = scaledTransfer(8, 4)

		ctx, cancel := context.WithCancel(context.Background())
		pr, pw := io.Pipe()
		sz := size
		errCh := make(chan error, 1)
		go func() {
			_, err := repo.Upload(ctx, "test-key", pr, UploadOptions{Size: &sz})
			errCh <- err
		}()
		go func() {
			pw.Write(make([]byte, size))
			pw.Close()
		}()

		select {
		case <-partReceived:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the first part request")
		}
		cancel()
		close(release)

		err := <-errCh
		if err == nil {
			t.Fatal("expected an error from the canceled upload")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected the caller's cancellation cause to remain errors.Is-matchable, got: %v", err)
		}

		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 1 {
			t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", len(cfg.abortRequests))
		}
		if cfg.abortRequests[0].uploadID != fakeUploadID {
			t.Errorf("abort uploadId = %q, want %q", cfg.abortRequests[0].uploadID, fakeUploadID)
		}
		// The abort reaching the server at all proves it ran on a live
		// (detached) cleanup context, not the caller's own - which is
		// already canceled by this point: a request built from it
		// would fail immediately, before ever reaching the server
		// (net/http checks ctx.Err() before sending), so abortRequests
		// would stay empty instead of recording exactly one call.
	})

	t.Run("abort succeeds", func(t *testing.T) {
		cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")
		repo.runTransfer = scaledTransfer(8, 4)

		sz := size
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(make([]byte, size)), UploadOptions{Size: &sz})
		if err == nil {
			t.Fatal("expected an error from a failing part upload")
		}
		if !strings.Contains(err.Error(), "simulated part failure") {
			t.Errorf("expected the original transfer cause to remain present, got: %v", err)
		}
		if errors.Is(err, ErrCleanupFailed) {
			t.Errorf("a successful abort must not carry ErrCleanupFailed, got: %v", err)
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 1 {
			t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", len(cfg.abortRequests))
		}
		if cfg.abortRequests[0].uploadID != fakeUploadID {
			t.Errorf("abort uploadId = %q, want %q", cfg.abortRequests[0].uploadID, fakeUploadID)
		}
	})

	t.Run("abort denied marks cleanup failure separately from the transfer cause", func(t *testing.T) {
		cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1, abortStatus: http.StatusForbidden, abortCode: "AccessDenied"}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")
		repo.runTransfer = scaledTransfer(8, 4)

		sz := size
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(make([]byte, size)), UploadOptions{Size: &sz})
		if err == nil {
			t.Fatal("expected an error from a failing part upload")
		}
		if !strings.Contains(err.Error(), "simulated part failure") {
			t.Errorf("expected the original transfer cause to remain present, got: %v", err)
		}
		if !errors.Is(err, ErrCleanupFailed) {
			t.Errorf("expected ErrCleanupFailed from the denied abort, got: %v", err)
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

	t.Run("cleanup starts only after every part worker returns", func(t *testing.T) {
		cfg := &multipartHandlerConfig{t: t, failUploadPartNum: 1, partDelay: 50 * time.Millisecond}
		client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))
		repo := NewS3ObjectRepository(client, "test-bucket")
		repo.runTransfer = scaledTransfer(8, 4)

		sz := size
		_, err := repo.Upload(context.Background(), "test-key", bytes.NewReader(make([]byte, size)), UploadOptions{Size: &sz})
		if err == nil {
			t.Fatal("expected an error")
		}
		cfg.mu.Lock()
		defer cfg.mu.Unlock()
		if len(cfg.abortRequests) != 1 {
			t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", len(cfg.abortRequests))
		}
		abortAt := cfg.abortRequests[0].receivedAt
		for i, respondedAt := range cfg.partRespondedAt {
			if abortAt.Before(respondedAt) {
				t.Errorf("abort received at %s, before part response %d sent at %s", abortAt, i, respondedAt)
			}
		}
	})
}

// TestRawS3ProgressDoesNotHideKnownLength covers "Seekable and
// progress-wrapped inputs": the same stable bytes and correct remaining
// length, supplied through a plain seekable reader and a
// progress-wrapped (Seek-hiding) reader with the same explicit size,
// must use identical part sizes and upload identical bytes; a plain
// seekable reader with an absent size option must still reach the same
// result through the SDK's own remaining-length discovery.
func TestRawS3ProgressDoesNotHideKnownLength(t *testing.T) {
	const length = 32
	payload := bigPayload(length)
	size := int64(length)

	run := func(t *testing.T, body io.Reader, options UploadOptions) ([]int64, []byte) {
		t.Helper()
		var mu sync.Mutex
		partSizesByNum := map[int]int64{}
		partBodies := map[int][]byte{}

		cfg := &multipartHandlerConfig{t: t}
		baseHandler := fakeMultipartHandler(cfg)
		handler := func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				q := r.URL.Query()
				if pn := q.Get("partNumber"); pn != "" && q.Get("uploadId") != "" {
					raw, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(raw))
					n, err := strconv.Atoi(pn)
					if err != nil {
						t.Errorf("unparseable partNumber %q", pn)
					} else {
						mu.Lock()
						partSizesByNum[n] = r.ContentLength
						partBodies[n] = append([]byte(nil), raw...)
						mu.Unlock()
					}
				}
			}
			baseHandler(w, r)
		}
		client, _ := newTestS3Client(t, http.HandlerFunc(handler))
		repo := NewS3ObjectRepository(client, "test-bucket")
		repo.runTransfer = scaledTransfer(8, 4)

		if _, err := repo.Upload(context.Background(), "test-key", body, options); err != nil {
			t.Fatalf("Upload: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		var got []byte
		var sizes []int64
		for n := 1; n <= len(partBodies); n++ {
			got = append(got, partBodies[n]...)
			sizes = append(sizes, partSizesByNum[n])
		}
		return sizes, got
	}

	seekableSizes, seekableBytes := run(t, bytes.NewReader(payload), UploadOptions{Size: &size})
	teeSizes, teeBytes := run(t, io.TeeReader(bytes.NewReader(payload), io.Discard), UploadOptions{Size: &size})
	absentSizes, absentBytes := run(t, bytes.NewReader(payload), UploadOptions{})

	for _, c := range []struct {
		name  string
		sizes []int64
		body  []byte
	}{
		{"progress-wrapped reader with the same known size", teeSizes, teeBytes},
		{"plain seekable reader with an absent size (SDK discovery)", absentSizes, absentBytes},
	} {
		if !reflect.DeepEqual(c.sizes, seekableSizes) {
			t.Errorf("%s: part sizes = %v, want %v (same as the plain seekable, known-size case)", c.name, c.sizes, seekableSizes)
		}
		if !bytes.Equal(c.body, seekableBytes) {
			t.Errorf("%s: uploaded bytes differ from the plain seekable case", c.name)
		}
	}
	if !bytes.Equal(seekableBytes, payload) {
		t.Errorf("uploaded bytes (%d) do not match the original %d-byte payload", len(seekableBytes), len(payload))
	}
}
