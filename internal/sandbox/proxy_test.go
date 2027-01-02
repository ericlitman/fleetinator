package sandbox

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
