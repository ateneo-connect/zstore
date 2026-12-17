package service

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/repository/objectstore/memstore"
)

// abortOutcomeRepo wraps a *memstore.Store but always fails Upload with
// an unmarked (retryable) network-ish cause joined with a cleanup
// failure whose outcome (denied or succeeded) must never change
// whether that transfer error is retried. This is the neutral
// equivalent of what a real S3 repository returns after a denied
// multipart abort: see TestNetworkFailureStaysRetryableWhenAbortDenied
// in internal/repository/objectstore for the provider-specific version
// of this same scenario through a real provider repository.
type abortOutcomeRepo struct {
	*memstore.Store
	aborts      int32
	abortDenied bool

	mu  sync.Mutex
	ids map[string]bool
}

func (r *abortOutcomeRepo) Upload(ctx context.Context, key string, rd io.Reader, options objectstore.UploadOptions) (string, error) {
	atomic.AddInt32(&r.aborts, 1)
	r.mu.Lock()
	r.ids[strings.Split(key, "/")[2]] = true // <prefix>/<file>/<upload_id>/shard_i
	r.mu.Unlock()
	io.Copy(io.Discard, rd)
	transferErr := errors.New("simulated network failure")
	if r.abortDenied {
		// The abort itself fails with something that would be
		// permanent if it were a transfer failure (AccessDenied) -
		// MarkCleanupFailed must still be the outermost marker, so
		// classification sees only ErrCleanupFailed here and never
		// mistakes this for the transfer being permanent.
		return "", errors.Join(transferErr, objectstore.MarkCleanupFailed(objectstore.MarkPermanent(errors.New("simulated AccessDenied on abort"))))
	}
	return "", transferErr
}

// TestUploadFileRetriesNetworkFailureWhenAbortDenied covers the
// "Transient transfer with permanent cleanup failure" scenario through
// UploadFile's whole-upload retry loop: a denied cleanup abort must not
// turn a retryable network failure into a single, non-retried attempt.
func TestUploadFileRetriesNetworkFailureWhenAbortDenied(t *testing.T) {
	withUploadRetryBackoff(t, func(int) time.Duration { return 0 })
	for _, c := range []struct {
		name        string
		abortDenied bool
	}{{"abort succeeds", false}, {"abort denied", true}} {
		t.Run(c.name, func(t *testing.T) {
			repo := &abortOutcomeRepo{Store: memstore.New("bucket-a", "s3"), abortDenied: c.abortDenied, ids: map[string]bool{}}
			registry := placement.NewBucketRegistry()
			if err := registry.RegisterBucket("bucket-a", repo); err != nil {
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
			if got := atomic.LoadInt32(&repo.aborts); got <= 2 {
				t.Errorf("repository Upload called %d times, want more than 2: a retryable network failure must be retried whatever the cleanup abort's outcome", got)
			}
			repo.mu.Lock()
			attempts := len(repo.ids) // one fresh upload_id per whole-upload attempt
			repo.mu.Unlock()
			if attempts != uploadRetryLimit {
				t.Errorf("fresh upload IDs seen = %d, want exactly %d (uploadRetryLimit): a retryable failure must exhaust every attempt", attempts, uploadRetryLimit)
			}
		})
	}
}
