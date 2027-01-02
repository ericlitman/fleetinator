package sandbox

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

type Policy struct {
	Allow []string `json:"allow"`
}

func (p *Policy) UnmarshalJSON(data []byte) error {
	if string(data) == `"deny-all"` {
		p.Allow = nil
		return nil
	}
	type policy Policy
	var v policy
	if json.Unmarshal(data, &v) != nil || len(v.Allow) == 0 {
		return errors.New("expected deny-all or an allowlist")
	}
	for i, name := range v.Allow {
		if !validHost(name) {
			return errors.New("invalid allowlist host")
		}
		v.Allow[i] = strings.ToLower(name)
	}
	*p = Policy(v)
	return nil
}

func (p Policy) MarshalJSON() ([]byte, error) {
	if len(p.Allow) == 0 {
		return []byte(`"deny-all"`), nil
	}
	type policy Policy
	return json.Marshal(policy(p))
}

var hostname = regexp.MustCompile(`^([a-zA-Z0-9]([a-zA-Z0-9-]*[a-zA-Z0-9])?\.)*[a-zA-Z]([a-zA-Z0-9-]*[a-zA-Z0-9])?$`)

func validHost(name string) bool {
	return hostname.MatchString(name) && net.ParseIP(name) == nil
}

func connectHost(r *http.Request) string {
	host, port, err := net.SplitHostPort(r.RequestURI)
	if err != nil || r.Method != http.MethodConnect || r.Proto != "HTTP/1.1" || port != "443" || host+":443" != r.RequestURI || !validHost(host) {
		return ""
	}
	return strings.ToLower(host)
}

var globalIPv6 = netip.MustParsePrefix("2000::/3")

var reserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

func publicAddresses(ips []net.IPAddr) []netip.Addr {
	var addresses []netip.Addr
	for _, ip := range ips {
		addr, ok := netip.AddrFromSlice(ip.IP)
		addr = addr.Unmap()
		if !ok || ip.Zone != "" || !addr.IsGlobalUnicast() || addr.IsPrivate() ||
			addr.Is6() && !globalIPv6.Contains(addr) ||
			slices.ContainsFunc(reserved, func(block netip.Prefix) bool { return block.Contains(addr) }) {
			return nil
		}
		addresses = append(addresses, addr)
	}
	return addresses
}

func dialPublic(ctx context.Context, host string) (net.Conn, error) {
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host+".")
	if err != nil {
		return nil, err
	}
	var d net.Dialer
	for _, addr := range publicAddresses(ips) {
		conn, err := d.DialContext(ctx, "tcp", netip.AddrPortFrom(addr, 443).String())
		if err == nil {
			return conn, nil
		}
	}
	return nil, errors.New("no reachable public address")
}

var errHelloRead = errors.New("client hello read")

type helloConn struct {
	net.Conn
	in io.Reader
}

func (c helloConn) Read(b []byte) (int, error) { return c.in.Read(b) }

func (c helloConn) Write([]byte) (int, error) { return 0, errHelloRead }

func readClientHello(client net.Conn, in io.Reader) (name string, read []byte) {
	var buf bytes.Buffer
	_ = tls.Server(helloConn{client, io.TeeReader(in, &buf)}, &tls.Config{GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		name = hello.ServerName
		return nil, errHelloRead
	}}).Handshake()
	return name, buf.Bytes()
}

type tunnel struct {
	cancel         context.CancelFunc
	client, remote net.Conn
}

func (t *tunnel) close() error {
	t.cancel()
	var err error
	for _, c := range []net.Conn{t.client, t.remote} {
		if c != nil {
			if e := c.Close(); !errors.Is(e, net.ErrClosed) {
				err = errors.Join(err, e)
			}
		}
	}
	return err
}

type Proxy struct {
	server  http.Server
	mu      sync.Mutex
	policy  Policy
	conns   map[net.Conn]struct{}
	tunnels map[*tunnel]struct{}
	dial    func(context.Context, string) (net.Conn, error)
}

func ListenUnix(path string) (*Proxy, error) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0666); err != nil {
		_ = l.Close()
		return nil, err
	}
	p := &Proxy{conns: make(map[net.Conn]struct{}), tunnels: make(map[*tunnel]struct{}), dial: dialPublic}
	p.server.Handler, p.server.ConnState = p, p.track
	p.server.ReadHeaderTimeout, p.server.ReadTimeout = 5*time.Second, 10*time.Second
	go func() { _ = p.server.Serve(l) }()
	return p, nil
}

func (p *Proxy) Close() error {
	return errors.Join(p.SetPolicy(Policy{}), p.server.Close())
}

func (p *Proxy) track(c net.Conn, state http.ConnState) {
	if state != http.StateNew && state != http.StateClosed {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case state == http.StateClosed:
		delete(p.conns, c)
	case len(p.policy.Allow) == 0:
		_ = c.Close()
	default:
		p.conns[c] = struct{}{}
	}
}

// SetPolicy replaces the policy and closes every open connection.
func (p *Proxy) SetPolicy(policy Policy) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.policy = policy
	var err error
	for c := range p.conns {
		if e := c.Close(); !errors.Is(e, net.ErrClosed) {
			err = errors.Join(err, e)
		}
		delete(p.conns, c)
	}
	for t := range p.tunnels {
		err = errors.Join(err, t.close())
		delete(p.tunnels, t)
	}
	return err
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	host := connectHost(r)
	p.mu.Lock()
	if host == "" || !slices.Contains(p.policy.Allow, host) {
		p.mu.Unlock()
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusForbidden)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	t := &tunnel{cancel: cancel}
	p.tunnels[t] = struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.tunnels, t)
		_ = t.close()
		p.mu.Unlock()
	}()

	remote, err := p.dial(ctx, host)
	p.mu.Lock()
	t.remote = remote
	if err != nil || ctx.Err() != nil || !slices.Contains(p.policy.Allow, host) {
		p.mu.Unlock()
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	client, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		p.mu.Unlock()
		return
	}
	t.client = client
	delete(p.conns, client)
	_, err = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n")
	p.mu.Unlock()
	if err != nil {
		return
	}
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	name, hello := readClientHello(client, rw.Reader)
	_ = client.SetReadDeadline(time.Time{})
	if !strings.EqualFold(name, host) {
		return
	}
	if _, err := remote.Write(hello); err != nil {
		return
	}
	go func() {
		_, _ = io.Copy(remote, rw.Reader)
		_ = remote.Close()
	}()
	_, _ = io.Copy(client, remote)
}
