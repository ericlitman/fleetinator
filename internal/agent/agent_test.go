//go:build unix

package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func TestAgentSendOnceAndTypedAPI(t *testing.T) {
	var (
		mu       sync.Mutex
		received telemetry.HostReport
		gotAuth  string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rep telemetry.HostReport
		if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		received = rep
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	ag, err := New(Config{
		Host:       "linux-1",
		ServerURL:  srv.URL,
		Token:      "tok-123",
		Interval:   DefaultInterval,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	ag.SetWorkers([]telemetry.WorkerHeartbeat{{WorkerID: "w1", SlotKind: "ci-linux", SlotIndex: 1, State: "running"}})

	rep, err := ag.SendOnce(context.Background())
	if err != nil {
		t.Fatalf("SendOnce: %v", err)
	}
	mu.Lock()
	authVal := gotAuth
	recVal := received
	mu.Unlock()
	if authVal != "Bearer tok-123" {
		t.Fatalf("expected bearer token, got %q", authVal)
	}
	if recVal.Host != "linux-1" || rep.CPUCores <= 0 || len(recVal.Workers) != 1 {
		t.Fatalf("unexpected telemetry payload: %+v", recVal)
	}

	agentSrv := httptest.NewServer(ag.Handler())
	defer agentSrv.Close()

	resp, err := agentSrv.Client().Get(agentSrv.URL + "/agent/v1/workers")
	if err != nil {
		t.Fatalf("unauth GET: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodGet, agentSrv.URL+"/agent/v1/workers", nil)
	req.Header.Set("Authorization", "Bearer tok-123")
	resp, err = agentSrv.Client().Do(req)
	if err != nil {
		t.Fatalf("auth GET: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with token, got %d", resp.StatusCode)
	}
}

func TestAgentValidationAndRedirectRejection(t *testing.T) {
	if _, err := New(Config{
		Host:      "linux-1",
		ServerURL: "http://remote.example.test:8325",
		Token:     "tok-secret",
		Interval:  DefaultInterval,
	}); err == nil {
		t.Fatal("expected cleartext non-loopback http:// with token to be rejected")
	}

	if _, err := New(Config{
		Host:      "linux-1",
		ServerURL: "https://x11.example.test:8325",
		Interval:  0,
	}); err == nil {
		t.Fatal("expected zero interval to be rejected")
	}
	if _, err := New(Config{
		Host:      "linux-1",
		ServerURL: "https://x11.example.test:8325",
		Interval:  -time.Second,
	}); err == nil {
		t.Fatal("expected negative interval to be rejected")
	}

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://127.0.0.1:8325/other", http.StatusFound)
	}))
	defer redirSrv.Close()

	ag, err := New(Config{
		Host:       "linux-1",
		ServerURL:  redirSrv.URL,
		Token:      "tok-secret",
		Interval:   DefaultInterval,
		HTTPClient: redirSrv.Client(),
	})
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	if _, err := ag.SendOnce(context.Background()); err == nil {
		t.Fatal("expected redirect response to be rejected")
	}
}
