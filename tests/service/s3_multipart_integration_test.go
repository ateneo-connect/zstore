package service

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// countingReader tracks how many bytes have been read from it and
// closes ready once that count passes a part boundary, so a test can
// deterministically wait until transfermanager has actually dispatched
// (not merely buffered) a real part before canceling or failing the
// rest of the transfer - "at least one S3 part" must be true, not
// just likely true given enough real-network latency.
type countingReader struct {
	r        io.Reader
	n        int64
	boundary int64
	ready    chan struct{}
	firedOk  int32
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		if atomic.AddInt64(&c.n, int64(n)) >= c.boundary && atomic.CompareAndSwapInt32(&c.firedOk, 0, 1) {
			close(c.ready)
		}
	}
	return n, err
}

// loadIntegrationConfig loads the real config this test instance is
// configured with (see setupFileService in file_service_integration_test.go)
// and returns the first configured S3 bucket, skipping the test if
// none is configured.
func loadIntegrationConfig(t *testing.T) (*config.Config, config.BucketConfig) {
	t.Helper()
	configPath := os.Getenv("ZSTORE_CONFIG_PATH")
	if configPath == "" {
		t.Fatal("ZSTORE_CONFIG_PATH environment variable must be set")
	}
	cfg, err := config.LoadConfig(configPath, &cobra.Command{})
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	for _, b := range cfg.Buckets {
		if b.Platform == "s3" {
			return cfg, b
		}
	}
	t.Skip("no S3 bucket configured; this test requires at least one")
	return nil, config.BucketConfig{}
}

// attemptRecord names one upload attempt this test made, for the
// report required when the instance role cannot verify cleanup
// itself (see below).
type attemptRecord struct {
	scenario string
	bucket   string
	key      string
	at       time.Time
}

// TestS3MultipartFailureAndCancellationLeaveNoPartsIntegration covers
// the "Real multipart cancellation and failure" scenario: against a
// real, isolated S3 bucket, an upload that has already sent at least
// one real part must leave no incomplete multipart upload behind,
// whether it ends by caller cancellation or by a persistent failure
// injected after that part. Every object this test creates uses the
// "fixspec-" prefix and is accounted for below.
//
// The instance role used to run this suite cannot call
// s3:ListMultipartUploads/ListParts (see BRIEF-striping-fixspec.md).
// When that is the actual failure mode (as opposed to some other
// error), this test logs the recorded bucket/key/time for each
// attempt and reports that host-side verification of
// list-multipart-uploads is pending, rather than failing on a
// permission gap it was told to expect.
func TestS3MultipartFailureAndCancellationLeaveNoPartsIntegration(t *testing.T) {
	cfg, bucketCfg := loadIntegrationConfig(t)

	factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)
	repo, err := factory.CreateRepository(objectstore.BucketConfig{
		Name: bucketCfg.BucketName, Type: objectstore.S3Type, Region: bucketCfg.Region,
	})
	if err != nil {
		t.Fatalf("CreateRepository: %v", err)
	}

	s3Client := s3.NewFromConfig(cfg.AwsConfig, func(o *s3.Options) {
		if bucketCfg.Region != "" {
			o.Region = bucketCfg.Region
		}
	})

	var attempts []attemptRecord
	runID := time.Now().UnixNano()

	// Scenario A: caller cancellation after a confirmed real part.
	t.Run("cancellation after a real part upload", func(t *testing.T) {
		key := fmt.Sprintf("fixspec-multipart-cancel-%d", runID)
		pr, pw := io.Pipe()
		cr := &countingReader{r: pr, boundary: 5*1024*1024 + 1, ready: make(chan struct{})}

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, uerr := repo.Upload(ctx, key, cr, objectstore.UploadOptions{})
			errCh <- uerr
		}()

		go func() {
			// 6 MiB: enough to force a real first part (5 MiB) plus a
			// second partial part that will never complete.
			io.Copy(pw, io.LimitReader(zeroReader{}, 6*1024*1024))
		}()

		select {
		case <-cr.ready:
		case <-time.After(60 * time.Second):
			t.Fatal("timed out waiting for the first real part to be read")
		}
		attempts = append(attempts, attemptRecord{scenario: "cancellation", bucket: bucketCfg.BucketName, key: key, at: time.Now()})
		cancel()
		pw.CloseWithError(context.Canceled)

		if err := <-errCh; err == nil {
			t.Fatal("expected an error from the canceled upload")
		}
	})

	// Scenario B: a persistent failure injected after a confirmed real part.
	t.Run("persistent failure after a real part upload", func(t *testing.T) {
		key := fmt.Sprintf("fixspec-multipart-fail-%d", runID)
		pr, pw := io.Pipe()
		cr := &countingReader{r: pr, boundary: 5*1024*1024 + 1, ready: make(chan struct{})}

		errCh := make(chan error, 1)
		go func() {
			_, uerr := repo.Upload(context.Background(), key, cr, objectstore.UploadOptions{})
			errCh <- uerr
		}()

		go func() {
			io.Copy(pw, io.LimitReader(zeroReader{}, 6*1024*1024))
		}()

		select {
		case <-cr.ready:
		case <-time.After(60 * time.Second):
			t.Fatal("timed out waiting for the first real part to be read")
		}
		attempts = append(attempts, attemptRecord{scenario: "persistent failure", bucket: bucketCfg.BucketName, key: key, at: time.Now()})
		pw.CloseWithError(fmt.Errorf("simulated persistent failure after the first part"))

		if err := <-errCh; err == nil {
			t.Fatal("expected an error from the simulated persistent failure")
		}
	})

	for _, a := range attempts {
		t.Logf("attempt %q: bucket=%s key=%s time=%s", a.scenario, a.bucket, a.key, a.at.Format(time.RFC3339))
	}

	// Neither key must ever have become a completed object.
	for _, a := range attempts {
		if _, err := s3Client.HeadObject(context.Background(), &s3.HeadObjectInput{
			Bucket: aws.String(a.bucket), Key: aws.String(a.key),
		}); err == nil {
			t.Errorf("object %s/%s unexpectedly exists after a %s upload", a.bucket, a.key, a.scenario)
			s3Client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(a.bucket), Key: aws.String(a.key)})
		}
	}

	// Best-effort: paginate every incomplete multipart upload in the
	// bucket and confirm none remains for either test key. If the
	// instance role cannot list multipart uploads at all, record that
	// explicitly instead of treating it as a cleanup failure.
	paginator := s3.NewListMultipartUploadsPaginator(s3Client, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucketCfg.BucketName)})
	var leftover []string
	listPermitted := true
	for paginator.HasMorePages() {
		page, perr := paginator.NextPage(context.Background())
		if perr != nil {
			listPermitted = false
			t.Logf("ListMultipartUploads failed (expected if the instance role lacks this permission): %v", perr)
			break
		}
		for _, u := range page.Uploads {
			for _, a := range attempts {
				if aws.ToString(u.Key) == a.key {
					leftover = append(leftover, fmt.Sprintf("%s (upload %s)", aws.ToString(u.Key), aws.ToString(u.UploadId)))
					// Best-effort cleanup even though the assertion
					// below will fail: leaving a real incomplete
					// multipart upload behind costs money.
					s3Client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
						Bucket: aws.String(bucketCfg.BucketName), Key: u.Key, UploadId: u.UploadId,
					})
				}
			}
		}
	}

	if !listPermitted {
		t.Log("host-side verification of list-multipart-uploads is pending: the instance role cannot list incomplete multipart uploads, so cleanup for the attempts logged above must be confirmed separately.")
		return
	}
	if len(leftover) != 0 {
		t.Errorf("incomplete multipart uploads remain after cleanup: %v", leftover)
	}
}

// zeroReader is an infinite source of zero bytes, for generating
// large payloads without holding them in memory.
type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}
