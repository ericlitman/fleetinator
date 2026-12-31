//go:build unix

package auth

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

func readRegularPrivateFile(f *os.File, path, label string) ([]byte, error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return nil, fmt.Errorf("stat %s %s: %w", label, path, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("%s %s must be a regular file", label, path)
	}
	if st.Uid != uint32(os.Geteuid()) {
		return nil, fmt.Errorf("%s %s must be owned by the current user", label, path)
	}
	if st.Mode&0o077 != 0 {
		return nil, fmt.Errorf("%s %s must not be group/world accessible (mode %04o)", label, path, st.Mode&0o777)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("read %s %s: %w", label, path, err)
	}
	return raw, nil
}

func readPrivateFile(path, label string) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s %s: %w", label, path, err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()
	return readRegularPrivateFile(f, path, label)
}

func readPrivateFileInPrivateDir(path, dirLabel, fileLabel string) ([]byte, error) {
	dir, base := filepath.Split(path)
	if base == "" || base == "." || base == ".." {
		return nil, fmt.Errorf("%s path %s must name a file", fileLabel, path)
	}
	dir = strings.TrimRight(dir, string(filepath.Separator))
	if dir == "" {
		if filepath.IsAbs(path) {
			dir = string(filepath.Separator)
		} else {
			dir = "."
		}
	}

	dirFD, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s %s: %w", dirLabel, dir, err)
	}
	defer func() { _ = unix.Close(dirFD) }()

	var dirStat unix.Stat_t
	if err := unix.Fstat(dirFD, &dirStat); err != nil {
		return nil, fmt.Errorf("stat %s %s: %w", dirLabel, dir, err)
	}
	if dirStat.Mode&unix.S_IFMT != unix.S_IFDIR {
		return nil, fmt.Errorf("%s %s must be a directory", dirLabel, dir)
	}
	if dirStat.Uid != uint32(os.Geteuid()) {
		return nil, fmt.Errorf("%s %s must be owned by the current user", dirLabel, dir)
	}
	if dirStat.Mode&0o077 != 0 {
		return nil, fmt.Errorf("%s %s must have mode 0700 (got %04o)", dirLabel, dir, dirStat.Mode&0o777)
	}

	fileFD, err := unix.Openat(dirFD, base, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s %s: %w", fileLabel, path, err)
	}
	f := os.NewFile(uintptr(fileFD), path)
	defer func() { _ = f.Close() }()
	return readRegularPrivateFile(f, path, fileLabel)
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
	raw, err := readPrivateFileInPrivateDir(path, "tokens directory", "tokens file")
	if err != nil {
		return nil, err
	}
	var tokens map[string]string
	if err := json.Unmarshal(raw, &tokens); err != nil {
		return nil, fmt.Errorf("decode tokens file: %w", err)
	}
	if tokens == nil {
		return nil, errors.New("tokens file must be a JSON object")
	}
	seen := make(map[string]string, len(tokens))
	for _, host := range slices.Sorted(maps.Keys(tokens)) {
		tok := tokens[host]
		if strings.TrimSpace(host) == "" || strings.TrimSpace(tok) == "" {
			return nil, errors.New("tokens file contains empty host or token")
		}
		if tok != strings.TrimSpace(tok) || strings.ContainsAny(tok, "\r\n") {
			return nil, fmt.Errorf("tokens file contains invalid whitespace for host %q", host)
		}
		if other, ok := seen[tok]; ok {
			return nil, fmt.Errorf("tokens file uses the same token for %q and %q", other, host)
		}
		seen[tok] = host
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

func BuildAuthenticatedEndpointURL(baseURL string, segments ...string) (string, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return "", errors.New("invalid server URL")
	}
	if u.User != nil {
		return "", errors.New("server URL must not embed credentials")
	}
	switch u.Scheme {
	case "https":
		if u.Hostname() == "" {
			return "", errors.New("server URL requires a hostname")
		}
	case "http":
		if !IsLoopbackHost(u.Hostname()) {
			return "", fmt.Errorf("refusing to send bearer token over cleartext http:// to %q; use https:// or a loopback IP", u.Hostname())
		}
	default:
		return "", fmt.Errorf("unsupported server URL scheme %q", u.Scheme)
	}
	u.Fragment = ""
	u.RawFragment = ""

	var sb strings.Builder
	sb.WriteString(strings.TrimRight(u.EscapedPath(), "/"))
	for _, seg := range segments {
		sb.WriteByte('/')
		sb.WriteString(url.PathEscape(seg))
	}
	joined := sb.String()
	decoded, err := url.PathUnescape(joined)
	if err != nil {
		return "", errors.New("invalid endpoint path")
	}
	u.Path = decoded
	u.RawPath = ""
	if u.EscapedPath() != joined {
		u.RawPath = joined
	}
	return u.String(), nil
}

func DisallowRedirects(_ *http.Request, _ []*http.Request) error {
	return errors.New("redirects are not permitted")
}

func IsLoopbackHost(host string) bool {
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

func sanitizeMessage(err error) string {
	if err == nil {
		return ""
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Sprintf("%s %s: %s", urlErr.Op, RedactURL(urlErr.URL), sanitizeMessage(urlErr.Err))
	}
	msg := err.Error()
	if strings.Contains(msg, "Location") {
		return "invalid redirect location"
	}
	if strings.Contains(msg, "://") || strings.Contains(msg, "@") {
		return "invalid URL"
	}
	return msg
}

func SanitizeError(err error) string {
	return sanitizeMessage(err)
}
