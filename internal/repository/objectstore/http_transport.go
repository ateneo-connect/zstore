package objectstore

import (
	"net"
	"net/http"
	"time"
)

// dialTimeout, tlsHandshakeTimeout and responseHeaderTimeout bound the S3
// and GCS HTTP clients, replacing the old per-Write upload stall guard
// (see the service package's C3 fix): a server that stops responding
// entirely - including during the final multipart commit, after every
// shard byte has already been sent - fails the request instead of
// hanging it. responseHeaderTimeout only measures the time from a
// request being fully sent to its response headers arriving, so it never
// limits how long a slow but steadily progressing upload may take to
// send its body.
const (
	dialTimeout           = 10 * time.Second
	tlsHandshakeTimeout   = 10 * time.Second
	responseHeaderTimeout = 60 * time.Second
)

// NewTimeoutTransport returns an *http.Transport cloned from
// http.DefaultTransport with dial, TLS handshake and response-header
// timeouts set, shared by the S3 and GCS client constructors so both
// backends are bounded the same way.
func NewTimeoutTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DialContext = (&net.Dialer{Timeout: dialTimeout}).DialContext
	t.TLSHandshakeTimeout = tlsHandshakeTimeout
	t.ResponseHeaderTimeout = responseHeaderTimeout
	return t
}

// NewTimeoutHTTPClient returns an *http.Client using
// NewUploadGuardedTransport (dial/TLS/response-header timeouts plus
// the shared upload-inactivity watchdog), for callers that take a
// whole *http.Client rather than just a transport.
func NewTimeoutHTTPClient() *http.Client {
	return &http.Client{Transport: NewUploadGuardedTransport()}
}
