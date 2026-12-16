package config

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"cloud.google.com/go/storage"
)

// serviceAccountKey holds the only fields google.FindDefaultCredentials
// reads from a service-account key file for the JWT bearer flow.
type serviceAccountKey struct {
	Type        string `json:"type"`
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri"`
}

// httpTransport pulls the unexported *http.Client field out of a
// *storage.Client, so the test can drive the exact RoundTripper
// loadGCSClient built without making it exported for production code.
func httpTransport(t *testing.T, client *storage.Client) http.RoundTripper {
	t.Helper()
	field := reflect.ValueOf(client).Elem().FieldByName("hc")
	hc := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Interface().(*http.Client)
	return hc.Transport
}

// requestedScope decodes the "scope" claim of the JWT bearer assertion a
// token request carries, without validating its signature - the token
// endpoint is a local fake, not Google's.
func requestedScope(t *testing.T, r *http.Request) string {
	t.Helper()
	if err := r.ParseForm(); err != nil {
		t.Fatalf("parse token request: %v", err)
	}
	assertion := r.PostForm.Get("assertion")
	parts := strings.Split(assertion, ".")
	if len(parts) != 3 {
		t.Fatalf("malformed JWT assertion: %q", assertion)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode JWT payload: %v", err)
	}
	var claims struct {
		Scope string `json:"scope"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("unmarshal JWT claims: %v", err)
	}
	return claims.Scope
}

// TestLoadGCSClientRequestsStorageScope checks that the transport
// loadGCSClient builds requests the storage scope when it fetches a
// token, so a real service-account credential isn't handed an empty
// scope and rejected by Google with "invalid_scope".
func TestLoadGCSClientRequestsStorageScope(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate test key: %v", err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal test key: %v", err)
	}
	privatePEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})

	var gotScope string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			gotScope = requestedScope(t, r)
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"access_token":"test-token","token_type":"Bearer","expires_in":3600}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	saKey := serviceAccountKey{
		Type:        "service_account",
		ClientEmail: "test@example-project.iam.gserviceaccount.com",
		PrivateKey:  string(privatePEM),
		TokenURI:    server.URL + "/token",
	}
	keyJSON, err := json.Marshal(saKey)
	if err != nil {
		t.Fatalf("marshal service account key: %v", err)
	}
	keyPath := filepath.Join(t.TempDir(), "test-service-account.json")
	if err := os.WriteFile(keyPath, keyJSON, 0o600); err != nil {
		t.Fatalf("write service account key: %v", err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", keyPath)

	client, err := loadGCSClient()
	if err != nil {
		t.Fatalf("loadGCSClient: %v", err)
	}
	defer client.Close()

	rt := httpTransport(t, client)
	req, err := http.NewRequest(http.MethodGet, server.URL+"/echo", nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	resp.Body.Close()

	if gotScope != storage.ScopeFullControl {
		t.Fatalf("token request scope = %q, want %q", gotScope, storage.ScopeFullControl)
	}
}
