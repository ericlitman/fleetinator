package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const testHostsJSON = `{
  "version": 1,
  "hosts": [
    {
      "host": "linux-1",
      "alwaysOn": true,
      "weight": 100,
      "os": "linux",
      "singleCore": 2652,
      "multiCore": 15182,
      "totalCpuCores": 16,
      "totalMemGb": 32,
      "capacityUnits": 4,
      "heavyRunSlots": 3
    }
  ]
}`

func TestTelemetryAuthStatusAndSIGHUPReload(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatalf("chmod dir: %v", err)
	}
	hostsPath := filepath.Join(dir, "hosts.json")
	if err := os.WriteFile(hostsPath, []byte(testHostsJSON), 0600); err != nil {
		t.Fatalf("write hosts.json: %v", err)
	}
	tokensPath := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensPath, []byte(`{"linux-1":"secret-tok-1","operator":"op-tok-1"}`), 0600); err != nil {
		t.Fatalf("write tokens.json: %v", err)
	}
	st, err := store.Open(ctx, filepath.Join(dir, "fleetinator.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := time.Date(2026, 12, 30, 18, 0, 0, 0, time.UTC)
	srv, err := New(Config{
		HostsPath:  hostsPath,
		TokensPath: tokensPath,
		Now:        func() time.Time { return now },
	}, st, telemetry.NewCache(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	body := `{"host":"linux-1","bootId":"boot-a","cpuUsedPercent":12.5,"memAvailRatio":0.75}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/linux-1", bytes.NewBufferString(body))
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST without auth: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/linux-1", bytes.NewBufferString(`null`))
	req.Header.Set("Authorization", "bearer secret-tok-1")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST null: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for null JSON, got %d", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/linux-1", bytes.NewBufferString(body+`{"extra":true}`))
	req.Header.Set("Authorization", "Bearer secret-tok-1")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST trailing JSON: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for trailing JSON, got %d", resp.StatusCode)
	}

	oversized := `{"host":"linux-1","bootId":"` + strings.Repeat("a", MaxTelemetryBodyBytes) + `"}`
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/linux-1", bytes.NewBufferString(oversized))
	req.Header.Set("Authorization", "Bearer secret-tok-1")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST oversized: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized telemetry payload, got %d", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/linux-1", bytes.NewBufferString(body))
	req.Header.Set("Authorization", "bearer secret-tok-1")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST with auth: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 with valid token, got %d", resp.StatusCode)
	}

	resp, err = ts.Client().Get(ts.URL + "/v1/status")
	if err != nil {
		t.Fatalf("unauth GET /v1/status: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /v1/status, got %d", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/v1/status", nil)
	req.Header.Set("Authorization", "Bearer secret-tok-1")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatalf("host token GET /v1/status: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for per-host token on /v1/status, got %d", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/v1/status", nil)
	req.Header.Set("Authorization", "Bearer op-tok-1")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /v1/status: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on operator /v1/status, got %d", resp.StatusCode)
	}
	var status StatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if len(status.Hosts) != 1 || status.Hosts[0].Freshness != telemetry.FreshnessFresh || status.Hosts[0].Telemetry == nil || status.Hosts[0].Telemetry.BootID != "boot-a" {
		t.Fatalf("unexpected status response: %+v", status)
	}

	if err := os.WriteFile(hostsPath, []byte(`{"version":1,"hosts":[{"host":"bad","weight":100,"os":"linux"}]}`), 0600); err != nil {
		t.Fatalf("write invalid hosts.json: %v", err)
	}
	if err := srv.Reload(); err == nil {
		t.Fatal("expected Reload to reject invalid hosts.json")
	}
	if _, ok := srv.Registry().Host("linux-1"); !ok {
		t.Fatal("expected prior good registry to remain active after failed reload")
	}

	replacedHosts := `{
  "version": 1,
  "hosts": [
    {
      "host": "linux-2",
      "alwaysOn": true,
      "weight": 100,
      "os": "linux",
      "singleCore": 2652,
      "multiCore": 15182,
      "totalCpuCores": 16,
      "totalMemGb": 32,
      "capacityUnits": 4,
      "heavyRunSlots": 3
    }
  ]
}`
	if err := os.WriteFile(hostsPath, []byte(replacedHosts), 0600); err != nil {
		t.Fatalf("write replaced hosts.json: %v", err)
	}
	if err := srv.Reload(); err != nil {
		t.Fatalf("Reload replaced hosts: %v", err)
	}
	if _, fresh := srv.cache.Get("linux-1"); fresh != telemetry.FreshnessMissing {
		t.Fatalf("expected removed host telemetry to be pruned, got %s", fresh)
	}

	if err := os.WriteFile(tokensPath, []byte(`{}`), 0600); err != nil {
		t.Fatalf("write empty tokens.json: %v", err)
	}
	if err := srv.Reload(); err != nil {
		t.Fatalf("Reload empty tokens: %v", err)
	}
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/v1/status", nil)
	req.Header.Set("Authorization", "Bearer op-tok-1")
	resp, err = ts.Client().Do(req)
	if err != nil {
		t.Fatalf("revoked GET /v1/status: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 after revoking all tokens, got %d", resp.StatusCode)
	}
}

func TestGraceWindowAndUnauthenticatedListenGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	hostsPath := filepath.Join(dir, "hosts.json")
	if err := os.WriteFile(hostsPath, []byte(testHostsJSON), 0600); err != nil {
		t.Fatalf("write hosts.json: %v", err)
	}
	st, err := store.Open(ctx, filepath.Join(dir, "fleetinator.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	neg := -time.Second
	if _, err := New(Config{HostsPath: hostsPath, GraceWindow: &neg}, st, nil); err == nil {
		t.Fatal("expected negative grace window to fail")
	}

	zero := time.Duration(0)
	now := time.Now()
	srv, err := New(Config{
		HostsPath:   hostsPath,
		GraceWindow: &zero,
		Now:         func() time.Time { return now },
	}, st, nil)
	if err != nil {
		t.Fatalf("zero grace New: %v", err)
	}
	if srv.inGraceWindow(now) {
		t.Fatal("expected zero grace window to be disabled immediately")
	}

	if err := srv.RunHTTP(ctx, "0.0.0.0:8325"); err == nil {
		t.Fatal("expected unauthenticated non-loopback listener to be rejected")
	}
	if err := srv.RunHTTP(ctx, ":8325"); err == nil {
		t.Fatal("expected unauthenticated wildcard listener to be rejected")
	}
}
