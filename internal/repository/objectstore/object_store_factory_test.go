package objectstore

import (
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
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
