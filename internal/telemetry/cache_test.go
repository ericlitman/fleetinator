package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCacheFreshnessTransitions(t *testing.T) {
	now := time.Date(2026, 12, 30, 18, 0, 0, 0, time.UTC)
	cache := NewCache(func() time.Time { return now })

	if _, state := cache.Get("linux-1"); state != FreshnessMissing {
		t.Fatalf("expected missing, got %s", state)
	}

	cache.Put(HostReport{Host: "linux-1", BootID: "b1"})
	if _, state := cache.Get("linux-1"); state != FreshnessFresh {
		t.Fatalf("expected fresh, got %s", state)
	}

	now = now.Add(25 * time.Second)
	if _, state := cache.Get("linux-1"); state != FreshnessStale {
		t.Fatalf("expected stale at 25s, got %s", state)
	}

	now = now.Add(40 * time.Second)
	if _, state := cache.Get("linux-1"); state != FreshnessSilent {
		t.Fatalf("expected silent at 65s, got %s", state)
	}

	cache.Delete("linux-1")
	if _, state := cache.Get("linux-1"); state != FreshnessMissing {
		t.Fatalf("expected missing after Delete, got %s", state)
	}
}

func TestPollShhwitchAccepts503DegradedPayload(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"hosts":{"linux-1":{"state":"watching","pools":{"codex":[{"instanceId":"codex_a"}]}}}}`))
	}))
	defer srv.Close()

	cache := NewCache(nil)
	snap := cache.PollShhwitchOnce(context.Background(), srv.Client(), srv.URL)
	if !snap.Reachable {
		t.Fatalf("expected reachable on 503 JSON payload, got error %q", snap.Error)
	}
	if snap.Hosts["linux-1"].State != "watching" {
		t.Fatalf("unexpected host state: %+v", snap.Hosts["linux-1"])
	}
}
