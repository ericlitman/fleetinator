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

func TestTelemetryAuthAndStatus(t *testing.T) {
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
		AgingRate:  1,
		Now:        func() time.Time { return now },
	}, st, telemetry.NewCache(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	body := `{"host":"linux-1","bootId":"boot-a","sampledAt":"2026-12-30T17:59:59Z","cpuUsedPercent":12.5,"memAvailRatio":0.75}`
	for host, authorization := range map[string]string{"linux-1": "", "unknown-host": "", "operator": "Bearer op-tok-1"} {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/"+host, bytes.NewBufferString(body))
		req.Header.Set("Authorization", authorization)
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatalf("POST to %s: %v", host, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("expected 401 for %s, got %d", host, resp.StatusCode)
		}
	}

	for name, invalid := range map[string]string{
		"null":          `null`,
		"trailing data": body + `{"extra":true}`,
		"missing host":  `{"sampledAt":"2026-12-30T17:59:59Z"}`,
		"other host":    `{"host":"linux-2","sampledAt":"2026-12-30T17:59:59Z"}`,
		"no sampledAt":  `{"host":"linux-1"}`,
	} {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/linux-1", bytes.NewBufferString(invalid))
		req.Header.Set("Authorization", "Bearer secret-tok-1")
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", name, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d", name, resp.StatusCode)
		}
	}

	oversized := `{"host":"linux-1","bootId":"` + strings.Repeat("a", MaxBodyBytes) + `"}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/telemetry/linux-1", bytes.NewBufferString(oversized))
	req.Header.Set("Authorization", "Bearer secret-tok-1")
	resp, err := ts.Client().Do(req)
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
}

func TestNewRequiresTokens(t *testing.T) {
	if _, err := New(Config{HostsPath: "hosts.json"}, nil, nil); err == nil || !strings.Contains(err.Error(), "tokens") {
		t.Fatalf("expected a missing tokens path to be rejected, got %v", err)
	}
}
