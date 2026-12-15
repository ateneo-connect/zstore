package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// abortOutcomeS3Handler serves CreateMultipartUpload, kills the
// connection on every UploadPart (a network error: no HTTP response
// at all), and answers AbortMultipartUpload with abortStatus (0 means
// 204 No Content; anything else is served as an S3 error, e.g.
// AccessDenied when a caller lacks s3:AbortMultipartUpload).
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
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}
}

func newAbortOutcomeS3Repo(t *testing.T, h http.Handler) *objectstore.S3ObjectRepository {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
		HTTPClient:  &http.Client{Transport: objectstore.NewUploadGuardedTransport()},
	}, func(o *s3.Options) { o.BaseEndpoint = aws.String(srv.URL); o.UsePathStyle = true })
	repo := objectstore.NewS3ObjectRepository(client, "bucket-a")
	return &repo
}

// TestNetworkFailureStaysRetryableWhenAbortDenied covers the "Retry
// classification" scenario end to end through a real
// S3ObjectRepository.Upload: a transient network failure during
// UploadPart must stay retryable whatever happens to the best-effort
// cleanup abort afterward, including an AccessDenied abort failure
// that S3ObjectRepository.Upload joins into the returned error.
// Retry classification must depend only on the transfer error.
func TestNetworkFailureStaysRetryableWhenAbortDenied(t *testing.T) {
	for _, c := range []struct {
		name        string
		abortStatus int
	}{{"abort succeeds", 0}, {"abort denied", http.StatusForbidden}} {
		t.Run(c.name, func(t *testing.T) {
			h := &abortOutcomeS3Handler{abortStatus: c.abortStatus}
			repo := newAbortOutcomeS3Repo(t, h)
			payload := bytes.Repeat([]byte{7}, 6*1024*1024) // > 5 MiB part: multipart

			_, err := repo.Upload(context.Background(), "k", bytes.NewReader(payload))
			if err == nil {
				t.Fatal("expected a network failure")
			}
			if got := atomic.LoadInt32(&h.aborts); got != 1 {
				t.Fatalf("AbortMultipartUpload called %d times, want exactly 1", got)
			}
			if !isRetryableUploadError(context.Background(), err) {
				t.Errorf("isRetryableUploadError(live ctx, %v) = false, want true: a network failure must stay retryable regardless of the cleanup abort's outcome", err)
			}
		})
	}
}

// TestUploadFileRetriesNetworkFailureWhenAbortDenied covers the same
// scenario through UploadFile's whole-upload retry loop: an
// AccessDenied cleanup abort must not turn a retryable network
// failure into a single, non-retried attempt.
func TestUploadFileRetriesNetworkFailureWhenAbortDenied(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	for _, c := range []struct {
		name        string
		abortStatus int
	}{{"abort succeeds", 0}, {"abort denied", http.StatusForbidden}} {
		t.Run(c.name, func(t *testing.T) {
			h := &abortOutcomeS3Handler{abortStatus: c.abortStatus}
			registry := placement.NewBucketRegistry()
			if err := registry.RegisterBucket("bucket-a", newAbortOutcomeS3Repo(t, h)); err != nil {
				t.Fatal(err)
			}
			fs := NewFileService(registry, newMemMetadataRepo(), placement.RoundRobinStrategy)
			src := tempFileWithData(t, makeTestData(6*1024*1024))

			err := fs.UploadFile(context.Background(), "unittest/abort-retry.bin", src, UploadParams{DataShards: 1, ParityShards: 1, BlockSize: 1024 * 1024})
			if err == nil {
				t.Fatal("expected the upload to fail: every attempt hits the same network failure")
			}
			// 2 shards (1 data + 1 parity): exactly one attempt each
			// (2 total) means the failure was never retried.
			if got := atomic.LoadInt32(&h.aborts); got <= 2 {
				t.Errorf("AbortMultipartUpload called %d times, want more than 2: a retryable network failure must be retried whatever the cleanup abort's outcome", got)
			}
		})
	}
}
