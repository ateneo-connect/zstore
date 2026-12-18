package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func responseError(status int) error {
	return &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      errors.New("http error"),
	}
}

// realS3PutObjectError drives a real *s3.Client's PutObject against a
// local httptest server that answers with status/code, and returns
// the resulting error exactly as the SDK's own deserializer produces
// it - wrapped in *s3shared.ResponseError and *awshttp.ResponseError,
// never a bare *smithyhttp.ResponseError the way responseError above
// hand-builds one. s3HTTPStatus must find the status through those
// real wrapper types, not only through a fixture that happens to
// match its own type assertion.
func realS3PutObjectError(t *testing.T, status int, code string) error {
	t.Helper()
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>m</Message></Error>`, code)
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("test-bucket"),
		Key:    aws.String("k"),
		Body:   strings.NewReader("small"),
	})
	if err == nil {
		t.Fatal("expected a failure from the fake S3 server")
	}
	return err
}

// realS3DeleteObjectError is realS3PutObjectError's counterpart for
// the Delete path, which (unlike Upload) never goes through
// transfermanager at all - a real DeleteObject error must still carry
// the same wrapper shape s3HTTPStatus has to see through.
func realS3DeleteObjectError(t *testing.T, status int, code string) error {
	t.Helper()
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>m</Message></Error>`, code)
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	_, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String("test-bucket"),
		Key:    aws.String("k"),
	})
	if err == nil {
		t.Fatal("expected a failure from the fake S3 server")
	}
	return err
}

// realS3ConnectionResetError drives a real *s3.Client's PutObject
// against a server that accepts the connection, then hijacks and
// closes it outright before writing any response - a network failure
// with no HTTP response at all, carrying HTTPStatusCode() 0 through
// the real wrapper types (confirmed by the review's scratch run).
func realS3ConnectionResetError(t *testing.T) error {
	t.Helper()
	handler := func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Fatal("ResponseWriter does not support hijacking")
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Fatalf("Hijack: %v", err)
		}
		conn.Close()
	}
	client, _ := newTestS3Client(t, http.HandlerFunc(handler))
	_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("test-bucket"),
		Key:    aws.String("k"),
		Body:   strings.NewReader("small"),
	})
	if err == nil {
		t.Fatal("expected a connection failure")
	}
	return err
}

// realS3TransportDeadlineError drives a real *s3.Client's PutObject
// against a server that never responds on its own - the handler only
// returns once the test unblocks it at cleanup, well after the
// assertion has already run - against a short http.Client.Timeout, so
// the deadline is the only thing that can ever end the call. This is
// deterministic without any fixed sleep on the outcome path: the
// client's own timeout, not a race against the handler, decides when
// the call returns.
func realS3TransportDeadlineError(t *testing.T) error {
	t.Helper()
	block := make(chan struct{})
	handler := func(w http.ResponseWriter, r *http.Request) {
		<-block
	}
	srv := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(func() {
		close(block)
		srv.Close()
	})
	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
		HTTPClient:  &http.Client{Transport: NewUploadGuardedTransport(), Timeout: 50 * time.Millisecond},
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(srv.URL)
		o.UsePathStyle = true
	})
	_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("test-bucket"),
		Key:    aws.String("k"),
		Body:   strings.NewReader("small"),
	})
	if err == nil {
		t.Fatal("expected a transport deadline failure")
	}
	return err
}

// TestS3UploadErrorClassification covers "Permanent S3 API codes" and
// "S3 status and transport classification": every S3 non-retryable API
// code, HTTP status precedence, and unknown/network failures, moved
// from service's TestIsRetryableUploadError and expanded to all eleven
// codes. Its real-client rows cover that same scenario's added clause
// ("the same outcomes hold for errors produced by a real S3 client
// against a local HTTP server") across its whole WHEN set: every
// listed HTTP status with an unknown API code, known-code precedence
// over a retryable status, a connection reset, and a transport
// deadline - not just the 403/400/409 subset a hand-built
// *smithyhttp.ResponseError happens to share a type assertion with.
func TestS3UploadErrorClassification(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		permanent bool
	}{
		{"access denied", &smithy.GenericAPIError{Code: "AccessDenied"}, true},
		{"all access disabled", &smithy.GenericAPIError{Code: "AllAccessDisabled"}, true},
		{"invalid access key id", &smithy.GenericAPIError{Code: "InvalidAccessKeyId"}, true},
		{"signature does not match", &smithy.GenericAPIError{Code: "SignatureDoesNotMatch"}, true},
		{"no such bucket", &smithy.GenericAPIError{Code: "NoSuchBucket"}, true},
		{"no such key", &smithy.GenericAPIError{Code: "NoSuchKey"}, true},
		{"invalid bucket name", &smithy.GenericAPIError{Code: "InvalidBucketName"}, true},
		{"invalid request", &smithy.GenericAPIError{Code: "InvalidRequest"}, true},
		{"invalid argument", &smithy.GenericAPIError{Code: "InvalidArgument"}, true},
		{"malformed xml", &smithy.GenericAPIError{Code: "MalformedXML"}, true},
		{"entity too large", &smithy.GenericAPIError{Code: "EntityTooLarge"}, true},
		{"wrapped access denied", fmt.Errorf("shard 2: bucket %q: %w", "b", &smithy.GenericAPIError{Code: "AccessDenied"}), true},
		{"unknown API code falls through to default", &smithy.GenericAPIError{Code: "SomeUnknownCode"}, false},
		{"throttled (429)", responseError(http.StatusTooManyRequests), false},
		{"request timeout (408)", responseError(http.StatusRequestTimeout), false},
		{"bad request (400)", responseError(http.StatusBadRequest), true},
		{"forbidden (403)", responseError(http.StatusForbidden), true},
		{"not found (404)", responseError(http.StatusNotFound), true},
		{"server error (500)", responseError(http.StatusInternalServerError), false},
		{"service unavailable (503)", responseError(http.StatusServiceUnavailable), false},
		{"plain network-ish error", errors.New("connection reset by peer"), false},
		{"known code takes precedence over status", errors.Join(&smithy.GenericAPIError{Code: "AccessDenied"}, responseError(http.StatusTooManyRequests)), true},
		// Real SDK error shapes (see N1): the client wraps the
		// deserialized status in *awshttp.ResponseError and then
		// *s3shared.ResponseError, which embed rather than %w-wrap
		// the underlying *smithyhttp.ResponseError, so it is never
		// itself a visited node - unlike the hand-built responseError
		// fixture above, which the regression this guards against
		// could not have caught.
		{"real client: 403 RequestTimeTooSkewed", realS3PutObjectError(t, http.StatusForbidden, "RequestTimeTooSkewed"), true},
		{"real client: 400 unknown code", realS3PutObjectError(t, http.StatusBadRequest, "SomeUnknownCode"), true},
		{"real client: 404 unknown code", realS3PutObjectError(t, http.StatusNotFound, "SomeUnknownCode"), true},
		{"real client: 409 unknown code", realS3PutObjectError(t, http.StatusConflict, "OperationAborted"), true},
		{"real client: 408 unknown code", realS3PutObjectError(t, http.StatusRequestTimeout, "SomeUnknownCode"), false},
		{"real client: 429 unknown code", realS3PutObjectError(t, http.StatusTooManyRequests, "SomeUnknownCode"), false},
		{"real client: 500 unknown code", realS3PutObjectError(t, http.StatusInternalServerError, "SomeUnknownCode"), false},
		{"real client: 503 unknown code", realS3PutObjectError(t, http.StatusServiceUnavailable, "SomeUnknownCode"), false},
		{"real client: known code precedence over retryable status (429)", realS3PutObjectError(t, http.StatusTooManyRequests, "AccessDenied"), true},
		{"real client: connection reset", realS3ConnectionResetError(t), false},
		{"real client: transport deadline", realS3TransportDeadlineError(t), false},
		{"real client, Delete path: 403 RequestTimeTooSkewed", realS3DeleteObjectError(t, http.StatusForbidden, "RequestTimeTooSkewed"), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isPermanentS3(c.err); got != c.permanent {
				t.Errorf("isPermanentS3(%v) = %v, want %v", c.err, got, c.permanent)
			}
			classified := classifyS3Error(c.err)
			if got := errors.Is(classified, ErrPermanent); got != c.permanent {
				t.Errorf("classifyS3Error(%v): errors.Is(_, ErrPermanent) = %v, want %v", c.err, got, c.permanent)
			}
			if !errors.Is(classified, c.err) {
				t.Errorf("classifyS3Error(%v) lost the original cause: %v", c.err, classified)
			}
		})
	}
}

// TestS3UploadErrorClassificationPreservesWrappedCauses covers "Wrapped
// S3 transfer diagnostics": classification through operation/multipart/
// joined wrappers must retain stall/cancellation causes and SDK error
// identity.
func TestS3UploadErrorClassificationPreservesWrappedCauses(t *testing.T) {
	cause := &smithy.GenericAPIError{Code: "AccessDenied"}
	wrapped := fmt.Errorf("op: %w", fmt.Errorf("multipart: %w", cause))
	classified := classifyS3Error(wrapped)
	if !errors.Is(classified, ErrPermanent) {
		t.Errorf("expected ErrPermanent through nested wrapping, got: %v", classified)
	}
	var target *smithy.GenericAPIError
	if !errors.As(classified, &target) || target != cause {
		t.Errorf("expected the original *smithy.GenericAPIError to remain discoverable via errors.As, got: %v", classified)
	}
}

// TestS3UploadClassificationIgnoresCleanupFailures covers "Cleanup
// traversal retains transfer siblings" and the denied/canceled/
// deadlined cleanup cases: a cleanup branch, in either join order, must
// never affect transfer classification, including when the transfer
// itself is permanent.
func TestS3UploadClassificationIgnoresCleanupFailures(t *testing.T) {
	transientTransfer := errors.New("transient network failure")
	permanentTransfer := &smithy.GenericAPIError{Code: "AccessDenied"}

	for _, cleanupCause := range []error{
		errors.New("AccessDenied"),
		context.Canceled,
		context.DeadlineExceeded,
	} {
		for _, transfer := range []error{transientTransfer, permanentTransfer} {
			wantPermanent := transfer == error(permanentTransfer)
			for _, order := range []string{"transfer-first", "cleanup-first"} {
				t.Run(fmt.Sprintf("%v/%s/%s", transfer, cleanupCause, order), func(t *testing.T) {
					var joined error
					if order == "transfer-first" {
						joined = errors.Join(transfer, MarkCleanupFailed(cleanupCause))
					} else {
						joined = errors.Join(MarkCleanupFailed(cleanupCause), transfer)
					}
					classified := classifyS3Error(joined)
					if got := errors.Is(classified, ErrPermanent); got != wantPermanent {
						t.Errorf("errors.Is(_, ErrPermanent) = %v, want %v", got, wantPermanent)
					}
					if !errors.Is(classified, ErrCleanupFailed) {
						t.Errorf("expected the cleanup branch to remain discoverable: %v", classified)
					}
					if !errors.Is(classified, transfer) {
						t.Errorf("expected the transfer cause to remain discoverable: %v", classified)
					}
				})
			}
		}
	}
}

// TestS3TransferMultipartLimitIsPermanent covers "Multipart part limit
// is permanent": an unknown-length S3 upload that exceeds a small
// test-only part limit must be classified permanent, using the SDK's
// actual MaxUploadParts wording rather than an invented typed error -
// whether or not the resulting multipart abort itself succeeds. A
// denied abort still carries ErrCleanupFailed and the UploadID, but
// must never change the permanent classification: cleanup failing
// must never turn a part-limit failure retryable (see the "Repository
// cleanup failure marking" requirement).
func TestS3TransferMultipartLimitIsPermanent(t *testing.T) {
	for _, c := range []struct {
		name        string
		abortStatus int
		abortCode   string
	}{
		{"abort succeeds", 0, ""},
		{"abort denied", http.StatusForbidden, "AccessDenied"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := &multipartHandlerConfig{t: t, abortStatus: c.abortStatus, abortCode: c.abortCode}
			client, _ := newTestS3Client(t, fakeMultipartHandler(cfg))

			// A tiny test-only part size and part limit of 2 - the
			// third part then exceeds it - instead of the default
			// 10,000-part limit, which would need an enormous payload;
			// drive transfermanager directly with the same abort
			// adapter the repository uses.
			adapter := &s3AbortAdapter{Client: client, originalCtx: context.Background(), bucket: "test-bucket", key: "test-key"}
			tm := transfermanager.New(adapter, func(o *transfermanager.Options) {
				o.PartSizeBytes = 8
				o.Concurrency = uploadConcurrency
				o.MultipartUploadThreshold = 8
				o.MaxUploadParts = 2
				o.FailTimeout = multipartAbortTimeout
			})

			// Non-seekable: a known (seekable) size would let
			// transfermanager auto-raise the part size to fit within
			// MaxUploadParts instead of ever exceeding it (see design
			// decision 2's size-based upsizing). 20 bytes needs a third
			// 8-byte part, past MaxUploadParts=2.
			payload := bigPayload(20)
			_, err := tm.UploadObject(context.Background(), &transfermanager.UploadObjectInput{
				Bucket: aws.String("test-bucket"),
				Key:    aws.String("test-key"),
				Body:   nonSeekableReader{bytes.NewReader(payload)},
			})
			if err == nil {
				t.Fatal("expected a MaxUploadParts failure")
			}
			classified := classifyS3Error(err)
			if !errors.Is(classified, ErrPermanent) {
				t.Errorf("expected ErrPermanent for a MaxUploadParts failure (abort outcome: %s), got: %v", c.name, classified)
			}
			if !strings.Contains(classified.Error(), "MaxUploadParts") {
				t.Errorf("expected the SDK's MaxUploadParts wording to remain in the error, got: %v", classified)
			}
			if c.abortStatus != 0 {
				if !errors.Is(classified, ErrCleanupFailed) {
					t.Errorf("expected ErrCleanupFailed on a denied abort, got: %v", classified)
				}
				var mu transfermanager.MultipartUploadError
				if !errors.As(classified, &mu) || mu.UploadID() != fakeUploadID {
					t.Errorf("expected the UploadID to remain discoverable, got: %v", classified)
				}
			}
			cfg.mu.Lock()
			n := len(cfg.abortRequests)
			cfg.mu.Unlock()
			if n != 1 {
				t.Errorf("AbortMultipartUpload called %d times, want exactly 1", n)
			}
		})
	}

	// Negative: a transient (non-part-limit) UploadPart failure on a
	// key that itself contains the SDK's part-limit wording must stay
	// unmarked. The part-limit rule must match that wording only on
	// the leaf node that actually carries it, never on some ancestor's
	// aggregate Error() text - which also contains every request URL
	// (so the object key) and, once abort also fails, the cleanup
	// branch's own text (which names the key too).
	for _, c := range []struct {
		name        string
		abortStatus int
	}{{"abort succeeds", 0}, {"abort denied", http.StatusForbidden}} {
		t.Run("key contains MaxUploadParts but the failure is transient/"+c.name, func(t *testing.T) {
			const key = "notes/MaxUploadParts.txt"
			h := &abortOutcomeS3Handler{abortStatus: c.abortStatus}
			repo := newAbortOutcomeS3Repo(t, h)

			_, err := repo.Upload(context.Background(), key, bytes.NewReader(bigPayload(6*1024*1024)), UploadOptions{})
			if err == nil {
				t.Fatal("expected a network failure")
			}
			if got := atomic.LoadInt32(&h.aborts); got != 1 {
				t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", got)
			}
			if errors.Is(err, ErrPermanent) {
				t.Errorf("the key's own text must not add a permanent decision to a transient failure: %v", err)
			}
		})
	}
}

// TestNetworkFailureStaysRetryableWhenAbortDenied covers the "Retry
// classification" scenario end to end through a real
// S3ObjectRepository.Upload: a transient network failure during
// UploadPart must stay retryable whatever happens to the best-effort
// cleanup abort afterward, including an AccessDenied abort failure
// that S3ObjectRepository.Upload joins into the returned error. Retry
// classification (via TransferErrorView) must depend only on the
// transfer error.
func TestNetworkFailureStaysRetryableWhenAbortDenied(t *testing.T) {
	for _, c := range []struct {
		name        string
		abortStatus int
	}{{"abort succeeds", 0}, {"abort denied", http.StatusForbidden}} {
		t.Run(c.name, func(t *testing.T) {
			h := &abortOutcomeS3Handler{abortStatus: c.abortStatus}
			repo := newAbortOutcomeS3Repo(t, h)
			payload := bigPayload(6 * 1024 * 1024) // > 5 MiB part: multipart

			_, err := repo.Upload(context.Background(), "k", bytes.NewReader(payload), UploadOptions{})
			if err == nil {
				t.Fatal("expected a network failure")
			}
			if got := atomic.LoadInt32(&h.aborts); got != 1 {
				t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", got)
			}
			if errors.Is(err, ErrPermanent) {
				t.Errorf("a network failure must never be marked permanent, got: %v", err)
			}
			if c.abortStatus != 0 && !errors.Is(err, ErrCleanupFailed) {
				t.Errorf("a denied abort must be marked ErrCleanupFailed, got: %v", err)
			}
		})
	}
}

// abortOutcomeS3Handler serves CreateMultipartUpload, kills the
// connection on every UploadPart (a network error: no HTTP response at
// all), and answers AbortMultipartUpload with abortStatus (0 means 204
// No Content; anything else is served as an S3 error, e.g. AccessDenied
// when a caller lacks s3:AbortMultipartUpload).
type abortOutcomeS3Handler struct {
	aborts      int32
	abortStatus int
}

func (h *abortOutcomeS3Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>up-1</UploadId></InitiateMultipartUploadResult>`)
	case r.Method == http.MethodPut && q.Get("partNumber") != "":
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close() // connection reset: a network error, not an S3 API error
		}
	case r.Method == http.MethodDelete && q.Get("uploadId") != "":
		atomic.AddInt32(&h.aborts, 1)
		if h.abortStatus == 0 {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(h.abortStatus)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>no s3:AbortMultipartUpload</Message></Error>`)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func newAbortOutcomeS3Repo(t *testing.T, h http.Handler) *S3ObjectRepository {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
		HTTPClient:  &http.Client{Transport: NewUploadGuardedTransport()},
	}, func(o *s3.Options) { o.BaseEndpoint = aws.String(srv.URL); o.UsePathStyle = true })
	repo := NewS3ObjectRepository(client, "bucket-a")
	return &repo
}
