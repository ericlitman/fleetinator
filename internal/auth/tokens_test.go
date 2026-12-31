//go:build unix

package auth

import (
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadHostTokensValidationAndSymlinkRejection(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "secrets")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	emptyPath := filepath.Join(dir, "empty.json")
	if err := os.WriteFile(emptyPath, []byte(`{}`), 0600); err != nil {
		t.Fatalf("write empty: %v", err)
	}
	emptyTokens, err := LoadHostTokens(emptyPath)
	if err != nil || len(emptyTokens) != 0 {
		t.Fatalf("expected empty JSON object to load for full revocation, got len=%d err=%v", len(emptyTokens), err)
	}

	nullPath := filepath.Join(dir, "null.json")
	if err := os.WriteFile(nullPath, []byte(`null`), 0600); err != nil {
		t.Fatalf("write null: %v", err)
	}
	if _, err := LoadHostTokens(nullPath); err == nil {
		t.Fatal("expected null tokens JSON to fail")
	}

	target := filepath.Join(dir, "real.tok")
	if err := os.WriteFile(target, []byte("secret-value\n"), 0600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	link := filepath.Join(dir, "link.tok")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := ReadTokenFile(link); err == nil {
		t.Fatal("expected symlink token file to be rejected")
	}

	linkDir := filepath.Join(t.TempDir(), "link-secrets")
	if err := os.Symlink(dir, linkDir); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}
	if _, err := LoadHostTokens(filepath.Join(linkDir, "empty.json")); err == nil {
		t.Fatal("expected symlinked tokens directory to be rejected")
	}
}

func TestBearerTokenTransportEndpointAndSanitization(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://example.test", nil)
	req.Header.Set("Authorization", "bearer my-secret-token")
	tok, ok := BearerToken(req)
	if !ok || tok != "my-secret-token" {
		t.Fatalf("expected case-insensitive bearer token, got ok=%v tok=%q", ok, tok)
	}

	if err := ValidateTokenTransport("https://x11.example.test:8325"); err != nil {
		t.Fatalf("expected https to pass: %v", err)
	}
	if err := ValidateTokenTransport("http://127.0.0.1:8325"); err != nil {
		t.Fatalf("expected loopback http to pass: %v", err)
	}
	if err := ValidateTokenTransport("http://100.64.0.1:8325"); err == nil {
		t.Fatal("expected remote http to be rejected")
	}
	if err := ValidateTokenTransport("https://user:topsecret@example.test/%ZZ"); err == nil || strings.Contains(err.Error(), "topsecret") {
		t.Fatalf("expected parse error without credentials, got %v", err)
	}

	endpoint, err := BuildEndpointURL("https://x11.example.test:8325/proxy?k=1#frag", "v1", "telemetry", "linux-1")
	if err != nil {
		t.Fatalf("BuildEndpointURL: %v", err)
	}
	if endpoint != "https://x11.example.test:8325/proxy/v1/telemetry/linux-1?k=1" {
		t.Fatalf("unexpected endpoint URL: %q", endpoint)
	}

	redacted := RedactURL("https://user:pass@x11.example.test:8325/v1/status?token=abc#frag")
	if strings.Contains(redacted, "pass") || strings.Contains(redacted, "abc") {
		t.Fatalf("expected credentials/query redacted, got %q", redacted)
	}

	sanitized := SanitizeError(&url.Error{
		Op:  "Get",
		URL: "https://u:secret@host.test/a?k=v",
		Err: errors.New(`failed to parse Location header "https://admin:redirsecret@other.test/%ZZ": invalid URL escape`),
	})
	if strings.Contains(sanitized, "secret") || strings.Contains(sanitized, "redirsecret") || strings.Contains(sanitized, "k=v") {
		t.Fatalf("expected sanitized error without secrets, got %q", sanitized)
	}
}
