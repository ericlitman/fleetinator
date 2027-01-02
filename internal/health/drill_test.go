package health_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/alerts"
	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/google/uuid"
)

func TestHarkDrill(t *testing.T) {
	if os.Getenv("FLEETINATOR_HARK_DRILL") != "1" {
		t.Skip("live Hark drill disabled")
	}
	webhook, err := url.Parse(os.Getenv("HARK_INFRA_WEBHOOK_URL"))
	if err != nil || webhook.Scheme != "https" || webhook.Host == "" || os.Getenv("HARK_AGENT_TOKEN") == "" || os.Getenv("HARK_INFRA_ONCALL_GROUP_ID") == "" {
		t.Fatal("requires Hark infrastructure credentials")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	hark := filepath.Join(home, "projects/internal-ops/data-retention/hark")
	if _, err := exec.LookPath(hark); err != nil {
		t.Fatal(err)
	}
	key := "fleetinator:drill:" + uuid.NewString()
	t.Log("drill key", key)
	type receipt struct {
		OK, Deduplicated, Resolved bool
		Delivered                  int
		PageID                     string
	}
	replies := make(chan receipt, 1)
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: auth.DisallowRedirects}
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]string
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		if payload["dedupKey"] != "fleetinator:pool-empty:unfret-mac" {
			if payload["action"] != "resolve" {
				t.Error("unexpected page", payload["dedupKey"])
			}
			_, _ = io.WriteString(w, `{"ok":true}`)
			return
		}
		payload["dedupKey"] = key
		payload["title"] = "Fleetinator drill: simulated pool outage"
		payload["body"] = "MOB-2089 drill. No action required."
		data, _ := json.Marshal(payload)
		resp, err := client.Post(webhook.String(), "application/json", bytes.NewReader(data))
		if err != nil {
			t.Error("Hark request failed")
			w.WriteHeader(502)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		var reply receipt
		if resp.StatusCode/100 != 2 || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&reply) != nil || !reply.OK {
			t.Error("Hark rejected drill", resp.StatusCode)
			w.WriteHeader(502)
			return
		}
		_ = json.NewEncoder(w).Encode(reply)
		select {
		case replies <- reply:
		default:
			t.Error("unexpected extra Hark request")
		}
	}))
	defer relay.Close()
	t.Setenv("HARK_INFRA_WEBHOOK_URL", relay.URL)
	t.Setenv("POSTHOG_PROJECT_TOKEN", "")
	defer func() {
		if t.Failed() {
			if err := alerts.Resolve(context.Background(), "fleetinator:pool-empty:unfret-mac", "Drill cleanup", ""); err != nil {
				t.Error(err)
			}
		}
	}()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name, data string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cfg := server.Config{AgingRate: 1, TokensPath: write("tokens.json", `{"operator":"operator-drill","invented":"agent-drill"}`),
		HostsPath: write("hosts.json", `{"version":1,"hosts":[{"host":"invented","os":"darwin","alwaysOn":true,"weight":1,"totalCpuCores":8,"totalMemGb":16,"capacityUnits":1,"singleCore":1,"multiCore":1,"heavyRunSlots":1,"ciSlots":{"unfret-mac":1}}]}`)}
	var base string
	start := func() func() {
		db, err := store.Open(t.Context(), filepath.Join(dir, "fleet.db"))
		if err != nil {
			t.Fatal(err)
		}
		srv, err := server.New(cfg, db, nil)
		if err != nil {
			t.Fatal(err)
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := l.Addr().String()
		base = "http://" + addr
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- srv.RunHTTP(ctx, addr) }()
		stop := sync.OnceFunc(func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
		for {
			select {
			case err := <-done:
				cancel()
				t.Fatalf("server exited: %v", err)
			case <-time.After(100 * time.Millisecond):
				if r, err := client.Get(base + "/health"); err == nil {
					_ = r.Body.Close()
					return stop
				}
			}
		}
	}
	post := func(path, token, body string) {
		req, err := http.NewRequestWithContext(t.Context(), "POST", base+"/v1/"+path, bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		r, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = r.Body.Close()
		if r.StatusCode/100 != 2 {
			t.Fatalf("%s: %d", path, r.StatusCode)
		}
	}
	sample := func() {
		post("telemetry/invented", "agent-drill", fmt.Sprintf(`{"host":"invented","bootId":"stable","sampledAt":%q,"cpuUsedPercent":1,"memAvailRatio":0.9,"memAvailGb":14,"simlock":{"maxRunning":2},"disks":[{"path":"/","freeGb":100}]}`, time.Now().UTC().Format(time.RFC3339Nano)))
	}
	wait := func() receipt {
		timeout := time.After(6 * time.Minute)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case reply := <-replies:
				t.Logf("receipt %+v", reply)
				return reply
			case <-timeout:
				t.Fatal("timed out waiting for Hark")
			case <-ticker.C:
				if t.Failed() {
					t.FailNow()
				}
				sample()
			}
		}
	}
	stop := start()
	defer func() { stop() }()
	sample()
	post("hosts/invented/drain", "operator-drill", "")
	first := wait()
	if first.Delivered <= 0 || first.PageID == "" || first.Deduplicated {
		t.Fatal("no new delivery")
	}
	stop()
	stop = start()
	sample()
	if again := wait(); !again.Deduplicated || again.PageID != first.PageID {
		t.Fatal("restart was not deduplicated")
	}
	post("hosts/invented/undrain", "operator-drill", "")
	if reply := wait(); !reply.Resolved || reply.PageID != first.PageID {
		t.Fatal("original page was not automatically resolved")
	}
	data, err := exec.CommandContext(t.Context(), hark, "status", first.PageID).Output()
	var status struct{ ID, Status, ResolvedAt string }
	if err != nil || json.Unmarshal(data, &status) != nil || status.ID != first.PageID || status.Status != "resolved" || status.ResolvedAt == "" {
		t.Fatal("hark status did not confirm resolution")
	}
	t.Log("resolved", status.ID, status.ResolvedAt)
}
