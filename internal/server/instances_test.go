package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/sandbox"
	"github.com/ericlitman/fleetinator/internal/store"
)

func TestPreviewAuthorized(t *testing.T) {
	s := Server{tokens: map[string]string{OperatorTokenKey: "operator-token", "host": "host-token"}}
	for _, tc := range []struct {
		key, authorization string
		want               bool
	}{
		{"operator-token", "", true},
		{"", "Bearer operator-token", true},
		{"wrong", "Bearer operator-token", true},
		{"operator-token", "Bearer wrong", true},
		{"host-token", "Bearer host-token", false},
		{"", "operator-token", false},
		{"", "", false},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("X-Agent37-Key", tc.key)
		r.Header.Set("Authorization", tc.authorization)
		if got := s.previewAuthorized(r); got != tc.want {
			t.Errorf("key=%q authorization=%q: got %t, want %t", tc.key, tc.authorization, got, tc.want)
		}
	}
}

type sandboxFixture struct {
	*fixture
	mu     sync.Mutex
	calls  []string
	boxes  []sandbox.Create
	answer func(w http.ResponseWriter, r *http.Request)
}

func newSandboxFixture(t *testing.T) *sandboxFixture {
	t.Helper()
	f := &sandboxFixture{fixture: newFixture(t)}
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.calls = append(f.calls, r.Method)
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sandboxes") {
			var box sandbox.Create
			if err := json.NewDecoder(r.Body).Decode(&box); err != nil {
				t.Errorf("create body: %v", err)
			}
			f.boxes = append(f.boxes, box)
		}
		answer := f.answer
		f.mu.Unlock()
		if answer != nil {
			answer(w, r)
		}
	}))
	t.Cleanup(agent.Close)
	f.write("hosts.json", fmt.Sprintf(`{"version":1,"hosts":[{"host":"linux-1","alwaysOn":true,"weight":100,"os":"linux","singleCore":1,"multiCore":1,"totalCpuCores":16,"totalMemGb":32,
		"capacityUnits":4,"heavyRunSlots":3,"containers":true,"capabilities":["runsc"],"ciSlots":{"unfret-linux":1},"agentUrl":%q}]}`, agent.URL))
	f.write("tokens.json", `{"linux-1":"tok-1","operator":"op"}`)
	f.restart()
	f.observe("boot-1", false)
	return f
}

func (f *sandboxFixture) observe(boot string, present bool) {
	f.t.Helper()
	f.now = f.now.Add(5 * time.Second)
	boxes := "[]"
	if present {
		data, err := json.Marshal([]any{f.boxes[len(f.boxes)-1].SandboxReport})
		if err != nil {
			f.t.Fatal(err)
		}
		boxes = string(data)
	}
	f.sample(`"bootId":"`+boot+`","runscReady":true,"sandboxes":`+boxes+`,"cpuUsedPercent":0,"memAvailRatio":1,"memAvailGb":32,"disks":[{"path":"/home/fleetinator-sandboxes","freeGb":100}]`, 0)
}

const sandboxBody = `{"template":"unfret-linux@1","resources":{"cpu":1,"memory":1,"disk":12},"metadata":{"owner_run_id":"run"},"network":"deny-all"}`

func (f *sandboxFixture) send(ctx context.Context, method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer op")
	w := httptest.NewRecorder()
	f.srv.Handler().ServeHTTP(w, r)
	return w
}

func (f *sandboxFixture) create() string {
	f.t.Helper()
	var box struct{ ID, Status string }
	if w := f.send(context.Background(), http.MethodPost, "/v1/instances", sandboxBody); w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &box) != nil {
		f.t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	return box.ID
}

func (f *sandboxFixture) statuses() string {
	f.t.Helper()
	var list struct{ Data []struct{ Status string } }
	f.call("op", http.MethodGet, "/v1/instances", "", http.StatusOK, &list)
	var out []string
	for _, i := range list.Data {
		out = append(out, i.Status)
	}
	return strings.Join(out, ",")
}

func (f *sandboxFixture) called(method string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.calls {
		if m == method {
			n++
		}
	}
	return n
}

func TestSandboxReconciliation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		run     func(f *sandboxFixture)
		want    string
		deletes int
	}{
		{"report without a boot ID keeps live sandboxes", func(f *sandboxFixture) {
			f.create()
			f.observe("boot-1", true)
			f.observe("", true)
		}, "running", 0},
		{"absent sandbox frees its slot", func(f *sandboxFixture) {
			f.create()
			f.observe("boot-1", true)
			f.observe("boot-1", false)
			f.observe("boot-1", false)
		}, "", 0},
		{"report sampled before the launch ended keeps the sandbox", func(f *sandboxFixture) {
			f.create()
			f.observe("boot-1", false)
			f.observe("boot-1", true)
			f.observe("boot-1", true)
		}, "running", 0},
		{"slotless reservation is not an instance", func(f *sandboxFixture) {
			f.call("op", http.MethodPost, "/v1/reservations", `{"idempotencyKey":"k","workloadKind":"unfret-linux","basePriority":4}`, http.StatusCreated, nil)
		}, "", 0},
		{"grant stranded by a server restart is released", func(f *sandboxFixture) {
			var res store.Reservation
			f.call("op", http.MethodPost, "/v1/reservations", `{"idempotencyKey":"k","workloadKind":"unfret-linux","slotKind":"unfret-linux","basePriority":4}`, http.StatusCreated, &res)
			f.restart()
			f.expect(res.ID, store.StateGranted, store.WorkerStarting)
			f.observe("boot-1", false)
			f.observe("boot-1", false)
			f.expect(res.ID, store.StateReleased, store.WorkerExited)
		}, "", 0},
		{"refused launch frees its slot", func(f *sandboxFixture) {
			f.answer = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusConflict) }
			f.send(context.Background(), http.MethodPost, "/v1/instances", sandboxBody)
		}, "", 0},
		{"uncertain launch keeps its slot until the agent removes the sandbox", func(f *sandboxFixture) {
			f.answer = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }
			f.send(context.Background(), http.MethodPost, "/v1/instances", sandboxBody)
		}, "starting", 1},
		{"canceled launch frees its slot after the agent removes the sandbox", func(f *sandboxFixture) {
			ctx, cancel := context.WithCancel(context.Background())
			f.answer = func(_ http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					cancel()
					<-r.Context().Done()
				} else if got := f.statuses(); got != "starting" {
					f.t.Errorf("instance is %q during cleanup, want starting", got)
				}
			}
			f.send(ctx, http.MethodPost, "/v1/instances", sandboxBody)
		}, "", 1},
		{"canceled deny-all keeps the sandbox", func(f *sandboxFixture) {
			id := f.create()
			ctx, cancel := context.WithCancel(context.Background())
			f.answer = func(_ http.ResponseWriter, r *http.Request) {
				cancel()
				time.Sleep(50 * time.Millisecond)
			}
			f.send(ctx, http.MethodPatch, "/v1/instances/"+id, `{"network":"deny-all"}`)
		}, "running", 0},
		{"canceled delete confirms the exit", func(f *sandboxFixture) {
			id := f.create()
			ctx, cancel := context.WithCancel(context.Background())
			f.answer = func(_ http.ResponseWriter, r *http.Request) {
				cancel()
				time.Sleep(50 * time.Millisecond)
			}
			f.send(ctx, http.MethodDelete, "/v1/instances/"+id, "")
		}, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSandboxFixture(t)
			tc.run(f)
			if got, deletes := f.statuses(), f.called(http.MethodDelete); got != tc.want || deletes != tc.deletes {
				t.Errorf("instances %q after %d deletes, want %q after %d", got, deletes, tc.want, tc.deletes)
			}
		})
	}
}

func TestSandboxStartsBeforeItRuns(t *testing.T) {
	f := newSandboxFixture(t)
	f.answer = func(_ http.ResponseWriter, r *http.Request) {
		if got := f.statuses(); got != "starting" {
			t.Errorf("instance is %q during launch, want starting", got)
		}
		f.observe("boot-1", false)
		f.observe("boot-1", false)
	}
	f.create()
	if got := f.statuses(); got != "running" {
		t.Errorf("instance is %q after launch, want running", got)
	}
}

func TestSandboxRequestsReachTheAgentIntact(t *testing.T) {
	f := newSandboxFixture(t)
	id := f.create()
	var got string
	f.answer = func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got = r.URL.EscapedPath() + "?" + r.URL.RawQuery + " " + string(body)
	}
	for _, tc := range []struct {
		path, body, want string
		status           int
	}{
		{"/preview/file/a%2Fb%20c/d?x=1;2", "", "/agent/v1/sandboxes/" + id + "/proxy/file/a%2Fb%20c/d?x=1;2 ", http.StatusOK},
		{"/exec", `{"command":"true"}`, "/agent/v1/sandboxes/" + id + `/exec? {"command":"true"}`, http.StatusOK},
		{"/exec", `{"command":""}`, "", http.StatusBadRequest},
		{"/exec", `{"command":"` + strings.Repeat("a", MaxBodyBytes) + `"}`, "", http.StatusRequestEntityTooLarge},
	} {
		got = ""
		if w := f.send(context.Background(), http.MethodPost, "/v1/instances/"+id+tc.path, tc.body); w.Code != tc.status || got != tc.want {
			t.Errorf("%s: %d, agent got %.120q, want %d %q", tc.path, w.Code, got, tc.status, tc.want)
		}
	}
}
