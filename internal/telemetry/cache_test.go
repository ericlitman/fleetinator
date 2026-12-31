package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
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
}

func TestPutRefusesOnlyDelayedReportsFromAnotherBoot(t *testing.T) {
	start := time.Date(2026, 12, 30, 18, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		bootID   string
		sampled  time.Duration
		received time.Duration
		accepted bool
	}{
		"same boot after a backward clock step":              {"new", -time.Hour, 5 * time.Second, true},
		"delayed report from the old boot":                   {"old", -time.Second, StaleAfter, false},
		"later boot":                                         {"newer", time.Second, 5 * time.Second, true},
		"later boot with a backward clock once stale":        {"newer", -time.Hour, StaleAfter + 1, true},
		"later boot with a backward clock while still fresh": {"newer", -time.Hour, 5 * time.Second, false},
	} {
		now := start
		cache := NewCache(func() time.Time { return now })
		cache.Put(HostReport{Host: "linux-1", BootID: "new", SampledAt: start})
		now = start.Add(tc.received)
		accepted := cache.Put(HostReport{Host: "linux-1", BootID: tc.bootID, SampledAt: start.Add(tc.sampled)})
		wantBoot, wantReceived := "new", start
		if tc.accepted {
			wantBoot, wantReceived = tc.bootID, now
		}
		rec, _ := cache.Get("linux-1")
		if accepted != tc.accepted || rec.Report.BootID != wantBoot || !rec.ReceivedAt.Equal(wantReceived) {
			t.Errorf("%s: accepted=%v boot=%s received=%v, want accepted=%v boot=%s received=%v",
				name, accepted, rec.Report.BootID, rec.ReceivedAt, tc.accepted, wantBoot, wantReceived)
		}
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

func TestPollShhwitchRejectsUnsafeURLWithoutLeakingIt(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"hosts":{}}`))
	}))
	defer srv.Close()

	cache := NewCache(nil)
	for _, raw := range []string{
		strings.Replace(srv.URL, "http://", "http://user:topsecret@", 1),
		"http://user:topsecret@127.0.0.1:8322/%ZZ",
		"file:///etc/hostname",
		"http:///health",
	} {
		snap := cache.PollShhwitchOnce(context.Background(), http.DefaultClient, raw)
		if snap.Reachable || snap.Error == "" || strings.Contains(snap.Error, "topsecret") {
			t.Errorf("expected a sanitized rejection of %q, got %+v", raw, snap)
		}
	}
}
