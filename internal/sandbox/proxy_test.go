package sandbox

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConnectHost(t *testing.T) {
	for _, tc := range []struct{ method, target, proto, want string }{
		{"CONNECT", "Registry.Npmjs.org:443", "HTTP/1.1", "registry.npmjs.org"},
		{"GET", "registry.npmjs.org:443", "HTTP/1.1", ""},
		{"CONNECT", "registry.npmjs.org:443", "HTTP/1.0", ""},
		{"CONNECT", "registry.npmjs.org:80", "HTTP/1.1", ""},
		{"CONNECT", "registry.npmjs.org", "HTTP/1.1", ""},
		{"CONNECT", "registry.npmjs.org:443/path", "HTTP/1.1", ""},
		{"CONNECT", "user@registry.npmjs.org:443", "HTTP/1.1", ""},
		{"CONNECT", "127.0.0.1:443", "HTTP/1.1", ""},
		{"CONNECT", "[::1]:443", "HTTP/1.1", ""},
		{"CONNECT", "*.npmjs.org:443", "HTTP/1.1", ""},
	} {
		r := &http.Request{Method: tc.method, RequestURI: tc.target, Proto: tc.proto}
		if got := connectHost(r); got != tc.want {
			t.Errorf("%s %s %s: got %q, want %q", tc.method, tc.target, tc.proto, got, tc.want)
		}
	}
}

func TestPublicAddresses(t *testing.T) {
	for _, ip := range []string{
		"0.0.0.0", "0.1.2.3", "127.0.0.2", "::1", "::",
		"10.0.0.1", "172.16.1.1", "192.168.0.1", "100.64.0.1", "100.127.255.255",
		"::ffff:100.64.1.1", "::ffff:127.0.0.1", "fc00::1", "fe80::1", "169.254.169.254",
		"224.1.2.3", "ff02::1", "255.255.255.255", "192.0.2.1", "198.18.1.1", "198.51.100.1",
		"203.0.113.1", "2001:db8::1", "3fff::1", "64:ff9b::a00:1",
	} {
		if got := publicAddresses([]net.IPAddr{{IP: net.ParseIP("1.1.1.1")}, {IP: net.ParseIP(ip)}}); len(got) != 0 {
			t.Errorf("accepted mixed result with %s", ip)
		}
	}
	for _, ip := range []string{"1.1.1.1", "2606:4700:4700::1111"} {
		if got := publicAddresses([]net.IPAddr{{IP: net.ParseIP(ip)}}); len(got) != 1 || got[0].String() != ip {
			t.Errorf("got %v for %s", got, ip)
		}
	}
}

func TestRevoke(t *testing.T) {
	for _, phase := range []string{"pending", "connected"} {
		t.Run(phase, func(t *testing.T) {
			started := make(chan struct{})
			remote, peer := net.Pipe()
			defer func() { _ = peer.Close() }()
			p := &Proxy{tunnels: make(map[*tunnel]struct{}), dial: func(ctx context.Context, host string) (net.Conn, error) {
				close(started)
				if phase == "pending" {
					<-ctx.Done()
				}
				return remote, nil
			}}
			srv := httptest.NewServer(p)
			defer srv.Close()
			var policy Policy
			if err := json.Unmarshal([]byte(`{"allow":["Registry.Npmjs.org"]}`), &policy); err != nil {
				t.Fatal(err)
			}
			for _, host := range []string{"registry.npmjs.org", "sub.registry.npmjs.org", "registry.npmjs.org.test"} {
				w := httptest.NewRecorder()
				p.ServeHTTP(w, httptest.NewRequest("CONNECT", host+":443", nil))
				if w.Code != http.StatusForbidden {
					t.Fatalf("allowed %s", host)
				}
				if err := p.SetPolicy(policy); err != nil {
					t.Fatal(err)
				}
			}
			c, err := net.Dial("tcp", srv.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if _, err := io.WriteString(c, "CONNECT registry.npmjs.org:443 HTTP/1.1\r\nHost: registry.npmjs.org:443\r\nConnection: close\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			<-started
			reader := bufio.NewReader(c)
			if phase == "connected" {
				line, err := reader.ReadString('\n')
				if err != nil || line != "HTTP/1.1 200 Connection Established\r\n" {
					t.Fatalf("CONNECT: %v %v", line, err)
				}
				if line, err = reader.ReadString('\n'); err != nil || line != "\r\n" {
					t.Fatalf("headers: %v %v", line, err)
				}
			}
			if err := p.SetPolicy(Policy{}); err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(reader)
			if err != nil || strings.Contains(string(data), "200") || phase == "connected" && len(data) != 0 {
				t.Fatalf("after revoke: %q, %v", data, err)
			}
			if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
				t.Fatalf("remote still open: %v", err)
			}
		})
	}
}

func TestTunnelRequiresAllowedServerName(t *testing.T) {
	for _, tc := range []struct {
		name, serverName, raw string
		relayed               bool
	}{
		{"allowed name", "Registry.Npmjs.org", "", true},
		{"other name on the same address", "other.example", "", false},
		{"no server name", "", "", false},
		{"plain HTTP", "", "GET / HTTP/1.1\r\nHost: other.example\r\n\r\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote, peer := net.Pipe()
			path := filepath.Join(t.TempDir(), "egress.sock")
			p, err := ListenUnix(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Close() }()
			p.dial = func(context.Context, string) (net.Conn, error) { return remote, nil }
			if err := p.SetPolicy(Policy{Allow: []string{"registry.npmjs.org"}}); err != nil {
				t.Fatal(err)
			}
			c := dialProxy(t, path)
			if _, err := io.WriteString(c, "CONNECT registry.npmjs.org:443 HTTP/1.1\r\nHost: registry.npmjs.org:443\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			const established = "HTTP/1.1 200 Connection Established\r\n\r\n"
			reply := make([]byte, len(established))
			if _, err := io.ReadFull(c, reply); err != nil || string(reply) != established {
				t.Fatalf("CONNECT: %q %v", reply, err)
			}
			go func() {
				if tc.raw != "" {
					_, _ = io.WriteString(c, tc.raw)
					return
				}
				_ = tls.Client(c, &tls.Config{ServerName: tc.serverName, InsecureSkipVerify: true}).Handshake()
			}()
			name, relayed := readClientHello(peer, peer)
			if (len(relayed) > 0) != tc.relayed || !strings.EqualFold(name, tc.serverName) && tc.relayed {
				t.Errorf("relayed %d bytes with server name %q, want relayed=%t", len(relayed), name, tc.relayed)
			}
		})
	}
}

func TestPolicyClosesIdleConnections(t *testing.T) {
	path := filepath.Join(t.TempDir(), "egress.sock")
	p, err := ListenUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	expectClosed := func(c net.Conn) {
		t.Helper()
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := c.Read(make([]byte, 1)); errors.Is(err, os.ErrDeadlineExceeded) {
			t.Error("idle connection stayed open")
		}
	}
	expectClosed(dialProxy(t, path))
	if err := p.SetPolicy(Policy{Allow: []string{"registry.npmjs.org"}}); err != nil {
		t.Fatal(err)
	}
	c := dialProxy(t, path)
	if _, err := io.WriteString(c, "CONNECT other.example:443 HTTP/1.1\r\nHost: other.example:443\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if resp, err := http.ReadResponse(bufio.NewReader(c), nil); err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("CONNECT: %v %v", resp, err)
	}
	if err := p.SetPolicy(Policy{}); err != nil {
		t.Fatal(err)
	}
	expectClosed(c)
}

func dialProxy(t *testing.T, path string) net.Conn {
	t.Helper()
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
