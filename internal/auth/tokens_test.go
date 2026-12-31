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

	for raw, wantHosts := range map[string]string{
		`{"operator":"dup-secret","mac-1":"other","linux-1":"dup-secret"}`: `"linux-1" and "operator"`,
		`{"linux-1":"dup-secret","mac-1":"dup-secret","operator":"other"}`: `"linux-1" and "mac-1"`,
	} {
		dupPath := filepath.Join(dir, "duplicate.json")
		if err := os.WriteFile(dupPath, []byte(raw), 0600); err != nil {
			t.Fatalf("write duplicate: %v", err)
		}
		_, err := LoadHostTokens(dupPath)
		if err == nil {
			t.Fatalf("expected a token shared by %s to be rejected", wantHosts)
		}
		if !strings.Contains(err.Error(), wantHosts) || strings.Contains(err.Error(), "dup-secret") {
			t.Fatalf("expected an error naming %s without the token, got %v", wantHosts, err)
		}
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

	for base, want := range map[string]string{
		"https://x11.example.test:8325":                "https://x11.example.test:8325/v1/telemetry/linux-1",
		"https://x11.example.test:8325/proxy?k=1#frag": "https://x11.example.test:8325/proxy/v1/telemetry/linux-1?k=1",
		"http://127.0.0.1:8325":                        "http://127.0.0.1:8325/v1/telemetry/linux-1",
		"http://[::1]:8325/":                           "http://[::1]:8325/v1/telemetry/linux-1",
	} {
		got, err := BuildAuthenticatedEndpointURL(base, "v1", "telemetry", "linux-1")
		if err != nil || got != want {
			t.Fatalf("BuildAuthenticatedEndpointURL(%q) = %q, %v; want %q", base, got, err, want)
		}
	}
	for _, base := range []string{
		"http://100.64.0.1:8325",
		"http://localhost:8325",
		"http://localhost.example.test:8325",
		"https://",
		"ftp://127.0.0.1",
		"",
		"https://user:topsecret@example.test",
		"http://user:topsecret@127.0.0.1:8325",
		"https://user:topsecret@example.test/%ZZ",
	} {
		got, err := BuildAuthenticatedEndpointURL(base, "v1", "status")
		if err == nil {
			t.Fatalf("expected %q to be rejected, got %q", base, got)
		}
		if strings.Contains(err.Error(), "topsecret") {
			t.Fatalf("expected an error without credentials, got %v", err)
		}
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
