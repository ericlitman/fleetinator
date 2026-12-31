//go:build unix

package auth

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

func readPrivateFile(path, label string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s %s: %w", label, path, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s %s: %w", label, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s %s must be a regular file", label, path)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s %s must not be group/world accessible (mode %04o)", label, path, info.Mode().Perm())
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("read %s %s: %w", label, path, err)
	}
	return raw, nil
}

func checkPrivateDir(dir, label string) error {
	f, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("open %s %s: %w", label, dir, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat %s %s: %w", label, dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s %s must be a directory", label, dir)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s %s must have mode 0700 (got %04o)", label, dir, info.Mode().Perm())
	}
	return nil
}

func ReadTokenFile(path string) (string, error) {
	raw, err := readPrivateFile(path, "token file")
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" || strings.ContainsAny(tok, "\r\n") {
		return "", fmt.Errorf("token file %s must contain a single non-empty line", path)
	}
	return tok, nil
}

func LoadHostTokens(path string) (map[string]string, error) {
	if path == "" {
		return nil, nil
	}
	if err := checkPrivateDir(filepath.Dir(path), "tokens directory"); err != nil {
		return nil, err
	}
	raw, err := readPrivateFile(path, "tokens file")
	if err != nil {
		return nil, err
	}
	var tokens map[string]string
	if err := json.Unmarshal(raw, &tokens); err != nil {
		return nil, fmt.Errorf("decode tokens file: %w", err)
	}
	if len(tokens) == 0 {
		return nil, errors.New("tokens file must define at least one host token")
	}
	for host, tok := range tokens {
		if strings.TrimSpace(host) == "" || strings.TrimSpace(tok) == "" {
			return nil, errors.New("tokens file contains empty host or token")
		}
		if tok != strings.TrimSpace(tok) || strings.ContainsAny(tok, "\r\n") {
			return nil, fmt.Errorf("tokens file contains invalid whitespace for host %q", host)
		}
	}
	return tokens, nil
}

func BearerToken(r *http.Request) (string, bool) {
	header := r.Header.Get("Authorization")
	if len(header) < 7 || !strings.EqualFold(header[:7], "bearer ") {
		return "", false
	}
	tok := strings.TrimSpace(header[7:])
	if tok == "" {
		return "", false
	}
	return tok, true
}

func ConstantTimeEqual(a, b string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func ValidateTokenTransport(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("parse server URL: %w", err)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		if u.Hostname() == "" {
			return errors.New("server URL requires a hostname")
		}
		return nil
	case "http":
		host := u.Hostname()
		if isLoopbackHost(host) {
			return nil
		}
		return fmt.Errorf("refusing to send bearer token over cleartext http:// to non-loopback host %q", host)
	default:
		return fmt.Errorf("unsupported server URL scheme %q", u.Scheme)
	}
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func RedactURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "<invalid-url>"
	}
	clean := url.URL{
		Scheme: u.Scheme,
		Host:   u.Host,
		Path:   u.Path,
	}
	return clean.String()
}

func SanitizeError(err error) string {
	if err == nil {
		return ""
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Sprintf("%s %s: %v", urlErr.Op, RedactURL(urlErr.URL), urlErr.Err)
	}
	return err.Error()
}
