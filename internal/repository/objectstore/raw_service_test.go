package objectstore_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

// rawConcurrencyGateGraceWindow is how long enter holds every call
// after the target count is reached, before releasing any of them: an
// extra worker beyond target needs time to also call enter and bump
// peak before release, or it is only sometimes observed (closing the
// barrier the instant the target-th call arrives races an extra
// worker's own arrival).
const rawConcurrencyGateGraceWindow = 200 * time.Millisecond

// rawConcurrencyGate lets a test server observe the true peak number
// of simultaneously in-flight calls, rather than relying on chance
// request timing: every call blocks in enter until at least target
// calls are in flight together, so a worker pool narrower than target
// is caught deterministically (peak never reaches target) and a pool
// exactly target wide is also caught deterministically (peak reaches
// target but, if the pool really is that size, never exceeds it). Once
// target is reached, the barrier still holds every call for
// rawConcurrencyGateGraceWindow before opening, so a worker beyond
// target reliably has time to arrive and be counted too. A pool
// narrower than target would otherwise block every call forever; the
// timeout bounds that instead of hanging until the suite's own
// timeout.
type rawConcurrencyGate struct {
	mu            sync.Mutex
	current, peak int
	target        int
	openOnce      sync.Once
	ch            chan struct{}
}

func newRawConcurrencyGate(target int) *rawConcurrencyGate {
	return &rawConcurrencyGate{target: target, ch: make(chan struct{})}
}

func (g *rawConcurrencyGate) enter() {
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
				time.Sleep(rawConcurrencyGateGraceWindow)
				close(g.ch)
			}()
		})
	}
	select {
	case <-g.ch:
	case <-time.After(5 * time.Second):
	}
}

func (g *rawConcurrencyGate) leave() {
	g.mu.Lock()
	g.current--
	g.mu.Unlock()
}

func (g *rawConcurrencyGate) peakInFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peak
}

// rawMultipartFake serves just enough of S3's REST-XML multipart
// protocol for a real transfermanager upload to drive against it,
// recording every part's Content-Length so this test can check actual
// repository tuning took effect. gate, if non-nil, observes the peak
// number of simultaneously in-flight UploadPart calls.
type rawMultipartFake struct {
	mu              sync.Mutex
	createCalls     int
	completeCalls   int
	putObjectCalls  int
	uploadPartSizes []int64
	gate            *rawConcurrencyGate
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
		if f.gate != nil {
			f.gate.enter()
			defer f.gate.leave()
		}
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
// MiB base part size and concurrency 3 as shard upload - the latter
// observed as the true peak number of simultaneously in-flight
// UploadPart calls, not the tuning constant - for both a plain
// file-like seekable reader and a progress-wrapped (non-seekable-
// looking) reader, each forwarding its known size (as cmd's upload-raw
// does, stating before wrapping), without any erasure coding or
// metadata publication.
func TestRawS3UploadUsesRepositoryTuning(t *testing.T) {
	const partSize = 5 * 1024 * 1024
	const concurrency = 3
	const total = 4 * partSize // 20 MiB: 4 parts, forcing all 3 workers busy at once

	for _, c := range []struct {
		name    string
		wrapTee bool
	}{
		{"plain reader", false},
		{"progress-wrapped reader", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			gate := newRawConcurrencyGate(concurrency)
			fake := &rawMultipartFake{gate: gate}
			factory := newRawTestFactory(t, fake)
			rawSvc := service.NewRawFileService(factory)

			payload := bigPayload(total)
			var body io.Reader = bytes.NewReader(payload)
			if c.wrapTee {
				body = io.TeeReader(body, io.Discard)
			}
			size := int64(total)

			err := rawSvc.UploadToRepository(context.Background(), "test-bucket", "test-key", body, objectstore.S3Type, "us-east-1", objectstore.UploadOptions{Size: &size})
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
			if len(fake.uploadPartSizes) != 4 {
				t.Fatalf("uploaded %d parts, want 4", len(fake.uploadPartSizes))
			}
			for _, size := range fake.uploadPartSizes {
				if size != partSize {
					t.Errorf("unexpected part size %d, want %d (repository tuning)", size, partSize)
				}
			}
			if peak := gate.peakInFlight(); peak != concurrency {
				t.Errorf("peak simultaneously in-flight UploadPart calls = %d, want exactly %d", peak, concurrency)
			}
		})
	}
}
