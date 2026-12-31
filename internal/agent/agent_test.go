//go:build unix

package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func TestAgentSendOnceAndTypedAPI(t *testing.T) {
	var received telemetry.HostReport
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	ag, err := New(Config{
		Host:       "linux-1",
		ServerURL:  srv.URL,
		Token:      "tok-123",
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
	if gotAuth != "Bearer tok-123" {
		t.Fatalf("expected bearer token, got %q", gotAuth)
	}
	if received.Host != "linux-1" || rep.CPUCores <= 0 || len(received.Workers) != 1 {
		t.Fatalf("unexpected telemetry payload: %+v", received)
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

func TestAgentRejectsCleartextRemoteTokenTransport(t *testing.T) {
	if _, err := New(Config{
		Host:      "linux-1",
		ServerURL: "http://remote.example.test:8325",
		Token:     "tok-secret",
	}); err == nil {
		t.Fatal("expected cleartext non-loopback http:// with token to be rejected")
	}
}
