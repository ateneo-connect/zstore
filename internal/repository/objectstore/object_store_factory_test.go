package objectstore

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestRequireTrailingSlash(t *testing.T) {
	if err := RequireTrailingSlash("data/file/"); err != nil {
		t.Errorf("RequireTrailingSlash(%q): unexpected error: %v", "data/file/", err)
	}
	if err := RequireTrailingSlash("data/file"); err == nil {
		t.Error("RequireTrailingSlash without a trailing slash: expected an error, got nil")
	}
}

// TestNewTimeoutTransport_CarriesConfiguredTimeouts covers C3: the
// transport shared by the S3 and GCS clients must carry a dial timeout,
// a TLS handshake timeout and a response-header timeout, replacing the
// old per-Write upload stall guard.
func TestNewTimeoutTransport_CarriesConfiguredTimeouts(t *testing.T) {
	tr := NewTimeoutTransport()
	if tr.ResponseHeaderTimeout != responseHeaderTimeout {
		t.Errorf("ResponseHeaderTimeout = %s, want %s", tr.ResponseHeaderTimeout, responseHeaderTimeout)
	}
	if tr.TLSHandshakeTimeout != tlsHandshakeTimeout {
		t.Errorf("TLSHandshakeTimeout = %s, want %s", tr.TLSHandshakeTimeout, tlsHandshakeTimeout)
	}
	if tr.DialContext == nil {
		t.Error("DialContext is nil, want a dialer with a dial timeout set")
	}
}

// TestGetS3Client_CarriesTimeoutTransport covers C3's other half: every
// S3 client the factory builds must use NewTimeoutTransport (wrapped
// in the shared upload watchdog - see NewUploadGuardedTransport), not
// the SDK's untimed default.
func TestGetS3Client_CarriesTimeoutTransport(t *testing.T) {
	f := NewObjectRepositoryFactory(aws.Config{}, nil)
	client, err := f.getS3Client("us-east-1")
	if err != nil {
		t.Fatalf("getS3Client: %v", err)
	}
	httpClient, ok := client.Options().HTTPClient.(*http.Client)
	if !ok {
		t.Fatalf("HTTPClient is %T, want *http.Client", client.Options().HTTPClient)
	}
	guarded, ok := httpClient.Transport.(*uploadWatchdogTransport)
	if !ok {
		t.Fatalf("Transport is %T, want *uploadWatchdogTransport", httpClient.Transport)
	}
	tr, ok := guarded.base.(*http.Transport)
	if !ok {
		t.Fatalf("underlying transport is %T, want *http.Transport", guarded.base)
	}
	if tr.ResponseHeaderTimeout != responseHeaderTimeout {
		t.Errorf("S3 client's ResponseHeaderTimeout = %s, want %s", tr.ResponseHeaderTimeout, responseHeaderTimeout)
	}
}

// TestS3TransferClientPreservesTransportAndChecksumPolicy covers
// wiring the transfer client to the existing regional S3 client: a
// repository built on a client configured with a non-default checksum
// policy (WhenRequired, instead of transfermanager's own WhenSupported
// default) must propagate that effective policy rather than silently
// reverting to transfermanager's default, and every request must still
// go through the guarded transport (observable as the upload-body
// watchdog taking effect; see TestUploadBodyStallCancelsBothProviderUploads
// for that assertion in detail - this test only checks the checksum
// policy carries through a real single-part PutObject).
func TestS3TransferClientPreservesTransportAndChecksumPolicy(t *testing.T) {
	var gotHeader http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Clone()
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	newClient := func(policy aws.RequestChecksumCalculation) *s3.Client {
		return s3.NewFromConfig(aws.Config{
			Region:                     "us-east-1",
			Credentials:                credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:                    func() aws.Retryer { return aws.NopRetryer{} },
			RequestChecksumCalculation: policy,
			HTTPClient:                 &http.Client{Transport: NewUploadGuardedTransport()},
		}, func(o *s3.Options) { o.BaseEndpoint = aws.String(srv.URL); o.UsePathStyle = true })
	}

	hasChecksumHeader := func(h http.Header) bool {
		for k := range h {
			if strings.Contains(strings.ToLower(k), "checksum") {
				return true
			}
		}
		return false
	}

	t.Run("WhenSupported: checksum header present", func(t *testing.T) {
		client := newClient(aws.RequestChecksumCalculationWhenSupported)
		repo := NewS3ObjectRepository(client, "test-bucket")
		if _, err := repo.Upload(context.Background(), "k", strings.NewReader("hello"), UploadOptions{}); err != nil {
			t.Fatalf("Upload: %v", err)
		}
		if !hasChecksumHeader(gotHeader) {
			t.Errorf("expected a checksum header/trailer with WhenSupported, got headers: %v", gotHeader)
		}
	})

	t.Run("WhenRequired: no checksum header without an explicit algorithm", func(t *testing.T) {
		client := newClient(aws.RequestChecksumCalculationWhenRequired)
		repo := NewS3ObjectRepository(client, "test-bucket")
		if _, err := repo.Upload(context.Background(), "k", strings.NewReader("hello"), UploadOptions{}); err != nil {
			t.Fatalf("Upload: %v", err)
		}
		if hasChecksumHeader(gotHeader) {
			t.Errorf("expected the client's WhenRequired policy to be propagated (no checksum header), got headers: %v", gotHeader)
		}
	})
}
