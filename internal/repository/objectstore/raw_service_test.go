package objectstore_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

// rawMultipartFake serves just enough of S3's REST-XML multipart
// protocol for a real transfermanager upload to drive against it,
// recording every part's Content-Length so this test can check actual
// repository tuning took effect.
type rawMultipartFake struct {
	mu              sync.Mutex
	createCalls     int
	completeCalls   int
	putObjectCalls  int
	uploadPartSizes []int64
}

const rawFakeUploadID = "raw-test-upload-id"

func (f *rawMultipartFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		f.mu.Lock()
		f.createCalls++
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, rawFakeUploadID)
	case r.Method == http.MethodPut && q.Get("partNumber") != "" && q.Get("uploadId") != "":
		f.mu.Lock()
		f.uploadPartSizes = append(f.uploadPartSizes, r.ContentLength)
		f.mu.Unlock()
		io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && q.Get("uploadId") != "":
		f.mu.Lock()
		f.completeCalls++
		f.mu.Unlock()
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Location>http://example.com</Location><Bucket>b</Bucket><Key>k</Key><ETag>"final"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == http.MethodPut:
		f.mu.Lock()
		f.putObjectCalls++
		f.mu.Unlock()
		io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// newRawTestFactory starts a local httptest server and returns a real
// *objectstore.ObjectRepositoryFactory pointed at it. S3's default
// virtual-hosted-style addressing reaches it via "<bucket>.localhost",
// which resolves to loopback (RFC 6761), so this exercises the same
// endpoint resolution a real S3 client uses - no path-style override,
// and no change to production factory code.
func newRawTestFactory(t *testing.T, handler http.Handler) *objectstore.ObjectRepositoryFactory {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)

	_, port, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	awsConfig := aws.Config{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:      func() aws.Retryer { return aws.NopRetryer{} },
		BaseEndpoint: aws.String("http://localhost:" + port),
	}
	return objectstore.NewObjectRepositoryFactory(awsConfig, nil)
}

// bigPayload returns n deterministic bytes, large enough to force a
// multipart transfer.
func bigPayload(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i % 256)
	}
	return data
}

// TestRawS3UploadUsesRepositoryTuning covers "Raw upload shares
// repository tuning": raw S3 upload, driven through RawFileService
// over a real factory-built S3ObjectRepository, must use the same 5
// MiB base part size, 5 MiB threshold, and concurrency 3 as shard
// upload - for both a plain file-like seekable reader and a
// progress-wrapped (non-seekable-looking) reader - without any
// erasure coding or metadata publication.
func TestRawS3UploadUsesRepositoryTuning(t *testing.T) {
	const partSize = 5 * 1024 * 1024
	const total = partSize + 1024*1024 // forces a second, smaller part

	for _, c := range []struct {
		name    string
		wrapTee bool
	}{
		{"plain reader", false},
		{"progress-wrapped reader", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := &rawMultipartFake{}
			factory := newRawTestFactory(t, fake)
			rawSvc := service.NewRawFileService(factory)

			payload := bigPayload(total)
			var body io.Reader = strings.NewReader(string(payload))
			if c.wrapTee {
				body = io.TeeReader(body, io.Discard)
			}

			err := rawSvc.UploadToRepository(context.Background(), "test-bucket", "test-key", body, objectstore.S3Type, "us-east-1")
			if err != nil {
				t.Fatalf("UploadToRepository: %v", err)
			}

			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.createCalls != 1 || fake.completeCalls != 1 {
				t.Fatalf("createCalls=%d completeCalls=%d, want a multipart upload (1 each)", fake.createCalls, fake.completeCalls)
			}
			if fake.putObjectCalls != 0 {
				t.Errorf("putObjectCalls = %d, want 0 for a multipart-sized raw upload", fake.putObjectCalls)
			}
			if len(fake.uploadPartSizes) != 2 {
				t.Fatalf("uploaded %d parts, want 2 (one full %d-byte part and one smaller remainder)", len(fake.uploadPartSizes), partSize)
			}
			wantSizes := map[int64]bool{partSize: false, 1024 * 1024: false}
			for _, size := range fake.uploadPartSizes {
				if _, ok := wantSizes[size]; !ok {
					t.Errorf("unexpected part size %d, want one of %d or %d (repository tuning)", size, partSize, 1024*1024)
					continue
				}
				wantSizes[size] = true
			}
			for size, seen := range wantSizes {
				if !seen {
					t.Errorf("never saw a part of size %d among %v", size, fake.uploadPartSizes)
				}
			}
		})
	}
}
