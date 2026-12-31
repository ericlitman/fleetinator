package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const placementHostsJSON = `{"version":1,"hosts":[
  {"host":"linux-1","alwaysOn":true,"weight":100,"os":"linux","singleCore":1,"multiCore":1,"totalCpuCores":16,"totalMemGb":32,"capacityUnits":4,"heavyRunSlots":3,"ciSlots":{"ci-linux":1}},
  {"host":"linux-2","alwaysOn":true,"weight":0,"os":"linux"}
]}`

type fixture struct {
	t   *testing.T
	dir string
	now time.Time
	st  *store.Store
	srv *Server
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, dir: t.TempDir(), now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	if err := os.Chmod(f.dir, 0700); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	f.write("hosts.json", placementHostsJSON)
	f.write("tokens.json", `{"linux-1":"tok-1","linux-2":"tok-2","operator":"op"}`)
	f.start()
	t.Cleanup(func() { _ = f.st.Close() })
	return f
}

func (f *fixture) write(name, content string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(content), 0600); err != nil {
		f.t.Fatalf("write %s: %v", name, err)
	}
}

func (f *fixture) start() {
	f.t.Helper()
	st, err := store.Open(context.Background(), filepath.Join(f.dir, "fleet.db"))
	if err != nil {
		f.t.Fatalf("store.Open: %v", err)
	}
	f.st = st
	f.srv, err = New(Config{
		HostsPath:  filepath.Join(f.dir, "hosts.json"),
		TokensPath: filepath.Join(f.dir, "tokens.json"),
		AgingRate:  1,
		Now:        func() time.Time { return f.now },
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, st, nil)
	if err != nil {
		f.t.Fatalf("server.New: %v", err)
	}
}

func (f *fixture) restart() {
	f.t.Helper()
	if err := f.st.Close(); err != nil {
		f.t.Fatalf("close store: %v", err)
	}
	f.start()
}

func (f *fixture) call(token, method, path, body string, wantStatus int, out any) {
	f.t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	f.srv.Handler().ServeHTTP(rec, req)
	if rec.Code != wantStatus {
		f.t.Fatalf("%s %s: got %d %s, want %d", method, path, rec.Code, rec.Body, wantStatus)
	}
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			f.t.Fatalf("%s %s: decode: %v", method, path, err)
		}
	}
}

const idleSample = `"cpuUsedPercent":0,"memAvailRatio":1,"memAvailGb":32,"disks":[{"path":"/","freeGb":100}]`

func (f *fixture) sampleBody(fields string, offset time.Duration) string {
	return `{"host":"linux-1","sampledAt":"` + f.now.Add(offset).Format(time.RFC3339Nano) + `",` + fields + `}`
}

func (f *fixture) sample(fields string, offset time.Duration) {
	f.t.Helper()
	f.call("tok-1", http.MethodPost, "/v1/telemetry/linux-1", f.sampleBody(fields, offset), http.StatusAccepted, nil)
}

func (f *fixture) report(bootID string) {
	f.t.Helper()
	f.sample(`"bootId":"`+bootID+`",`+idleSample, 0)
}

func (f *fixture) reserve(key, extra string) store.Reservation {
	f.t.Helper()
	var res store.Reservation
	f.call("op", http.MethodPost, "/v1/reservations", `{"idempotencyKey":"`+key+`","workloadKind":"test","basePriority":4,"cpuCores":1`+extra+`}`, http.StatusCreated, &res)
	return res
}

func (f *fixture) reconcileAfter(d time.Duration) {
	f.t.Helper()
	f.now = f.now.Add(d)
	if err := f.srv.Reconcile(context.Background(), f.srv.config().reg); err != nil {
		f.t.Fatalf("Reconcile: %v", err)
	}
}

func (f *fixture) expect(id string, state store.State, worker store.WorkerState) {
	f.t.Helper()
	var res store.Reservation
	f.call("op", http.MethodGet, "/v1/reservations/"+id, "", http.StatusOK, &res)
	if res.State != state || res.WorkerState != worker {
		f.t.Fatalf("reservation is %s with worker %q, want %s with %q", res.State, res.WorkerState, state, worker)
	}
}

func (f *fixture) pick() scorer.Decision {
	f.t.Helper()
	var d scorer.Decision
	f.call("op", http.MethodPost, "/v1/pick", `{"workloadKind":"probe","cpuCores":1}`, http.StatusOK, &d)
	return d
}

const ciSlot = `,"slotKind":"ci-linux"`

func TestSilentWorkerKeepsItsSlotUntilAReleasePath(t *testing.T) {
	for name, free := range map[string]struct {
		release func(f *fixture, res store.Reservation)
		worker  store.WorkerState
	}{
		"confirm-exit": {func(f *fixture, res store.Reservation) {
			f.call("tok-1", http.MethodPost, "/v1/workers/"+res.WorkerID+"/confirm-exit", "", http.StatusOK, nil)
		}, store.WorkerExited},
		"changed bootId": {func(f *fixture, _ store.Reservation) { f.report("boot-2") }, store.WorkerExited},
		"force-release": {func(f *fixture, res store.Reservation) {
			f.call("op", http.MethodPost, "/v1/workers/"+res.WorkerID+"/force-release", `{"reason":"stuck"}`, http.StatusOK, nil)
		}, store.WorkerForceReleased},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.report("boot-1")
			res := f.reserve("job", ciSlot)
			waiting := f.reserve("next", ciSlot)
			f.expect(res.ID, store.StateGranted, store.WorkerStarting)
			f.expect(waiting.ID, store.StatePending, "")

			f.reconcileAfter(telemetry.SilentAfter)
			f.expect(res.ID, store.StateGranted, store.WorkerStarting)
			f.reconcileAfter(time.Second)
			f.expect(res.ID, store.StateUnknown, store.WorkerUnknown)

			f.restart()
			f.reconcileAfter(StartupGraceWindow)
			f.expect(res.ID, store.StateUnknown, store.WorkerUnknown)

			f.report("boot-1")
			f.report("")
			f.report("boot-1")
			f.call("op", http.MethodPost, "/v1/assignments/"+res.AssignmentID+"/release", "", http.StatusConflict, nil)
			f.call("op", http.MethodPost, "/v1/workers/"+res.WorkerID+"/confirm-exit", "", http.StatusUnauthorized, nil)
			f.call("tok-2", http.MethodPost, "/v1/workers/"+res.WorkerID+"/confirm-exit", "", http.StatusUnauthorized, nil)
			f.reconcileAfter(0)
			f.expect(res.ID, store.StateUnknown, store.WorkerUnknown)
			f.expect(waiting.ID, store.StatePending, "")
			if d := f.pick(); d.Outcome != scorer.OutcomeQueued {
				t.Fatalf("expected a host with unknown work to be excluded, got %+v", d)
			}

			for range 2 {
				free.release(f, res)
				f.reconcileAfter(0)
				f.expect(res.ID, store.StateReleased, free.worker)
				f.expect(waiting.ID, store.StateGranted, store.WorkerStarting)
			}
			var log DecisionsResponse
			f.call("op", http.MethodGet, "/v1/decisions?host=linux-1", "", http.StatusOK, &log)
			if len(log.Decisions) != 3 || log.Decisions[1].Outcome != "released" || log.Decisions[1].ReservationID != res.ID {
				t.Fatalf("expected placed, released, placed in the audit log, got %+v", log.Decisions)
			}
		})
	}
}

func TestStartupGraceProtectsLiveWork(t *testing.T) {
	f := newFixture(t)
	f.report("boot-1")
	res := f.reserve("job", ciSlot)
	f.restart()
	f.reconcileAfter(StartupGraceWindow - time.Nanosecond)
	f.expect(res.ID, store.StateGranted, store.WorkerStarting)
	f.report("boot-1")
	f.reconcileAfter(time.Second)
	f.expect(res.ID, store.StateGranted, store.WorkerStarting)

	f.restart()
	f.reconcileAfter(StartupGraceWindow)
	f.expect(res.ID, store.StateUnknown, store.WorkerUnknown)
}

func TestCallerReleaseDrainsWorker(t *testing.T) {
	f := newFixture(t)
	f.report("boot-1")
	res := f.reserve("job", ciSlot)
	f.call("op", http.MethodPost, "/v1/assignments/"+res.AssignmentID+"/release", "", http.StatusOK, nil)
	f.expect(res.ID, store.StateGranted, store.WorkerDraining)
	f.call("op", http.MethodPost, "/v1/assignments/"+res.AssignmentID+"/heartbeat", "", http.StatusConflict, nil)
	waiting := f.reserve("next", ciSlot)
	f.expect(waiting.ID, store.StatePending, "")

	f.reconcileAfter(telemetry.SilentAfter + time.Second)
	f.report("boot-1")
	f.reconcileAfter(0)
	f.expect(res.ID, store.StateUnknown, store.WorkerDraining)
	f.expect(waiting.ID, store.StatePending, "")
	if d := f.pick(); d.Outcome != scorer.OutcomeQueued {
		t.Fatalf("expected a host with unknown work to be excluded, got %+v", d)
	}
	f.call("tok-1", http.MethodPost, "/v1/workers/"+res.WorkerID+"/confirm-exit", "", http.StatusOK, nil)
	f.expect(res.ID, store.StateReleased, store.WorkerExited)
	f.expect(waiting.ID, store.StateGranted, store.WorkerStarting)
}

func TestDelayedPreRebootReportIsIgnored(t *testing.T) {
	f := newFixture(t)
	f.sample(`"bootId":"boot-2",`+idleSample, 10*time.Second)
	res := f.reserve("job", ciSlot)
	var ack struct{ Accepted, Stale bool }
	f.call("tok-1", http.MethodPost, "/v1/telemetry/linux-1", f.sampleBody(`"bootId":"boot-1",`+idleSample, 0), http.StatusAccepted, &ack)
	if ack.Accepted || !ack.Stale {
		t.Errorf("expected the delayed report to be refused as stale, got %+v", ack)
	}
	f.expect(res.ID, store.StateGranted, store.WorkerStarting)
	var status StatusResponse
	f.call("op", http.MethodGet, "/v1/status", "", http.StatusOK, &status)
	if boot := status.Hosts[0].Telemetry.BootID; boot != "boot-2" {
		t.Errorf("cached boot is %q, want boot-2", boot)
	}
}

func TestGrantsBeforeTheNextReportConsumeItsCapacity(t *testing.T) {
	const mac = `{"version":1,"hosts":[{"host":"linux-1","alwaysOn":true,"weight":100,"os":"darwin","singleCore":1,"multiCore":1,
		"totalCpuCores":16,"totalMemGb":64,"capacityUnits":4,"heavyRunSlots":3}]}`
	for name, tc := range map[string]struct{ before, request, after string }{
		"cpu":        {`"cpuUsedPercent":50,"memAvailRatio":1,"memAvailGb":64`, `"cpuCores":6`, `"cpuUsedPercent":62.5,"memAvailRatio":1,"memAvailGb":64`},
		"memory":     {`"cpuUsedPercent":0,"memAvailRatio":0.25,"memAvailGb":16`, `"cpuCores":0,"memGb":12`, `"cpuUsedPercent":0,"memAvailRatio":0.2,"memAvailGb":12`},
		"simulators": {`"cpuUsedPercent":0,"memAvailRatio":1,"memAvailGb":64,"simlock":{"running":1,"maxRunning":2}`, `"cpuCores":0,"needsSimulator":true`, `"cpuUsedPercent":0,"memAvailRatio":1,"memAvailGb":64,"simlock":{"running":1,"maxRunning":2}`},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.write("hosts.json", mac)
			if err := f.srv.Reload(); err != nil {
				t.Fatalf("Reload: %v", err)
			}
			const disks = `,"disks":[{"path":"/","freeGb":100}]`
			f.sample(tc.before+disks, 0)
			f.now = f.now.Add(time.Second)
			reserve := func(key string) (res store.Reservation) {
				f.call("op", http.MethodPost, "/v1/reservations", `{"idempotencyKey":"`+key+`","workloadKind":"test","basePriority":4,`+tc.request+`}`, http.StatusCreated, &res)
				return res
			}
			first, second := reserve("first"), reserve("second")
			f.expect(first.ID, store.StateActive, "")
			f.expect(second.ID, store.StatePending, "")

			f.now = f.now.Add(time.Second)
			f.sample(tc.after+disks, 0)
			f.reconcileAfter(0)
			f.expect(second.ID, store.StateActive, "")
		})
	}
}

func TestGrantsStayPendingWhateverTheAgentClockAndLockWait(t *testing.T) {
	const halfBusy = `"cpuUsedPercent":50,"memAvailRatio":1,"memAvailGb":32,"disks":[{"path":"/","freeGb":100}]`
	t.Run("agent clock ahead", func(t *testing.T) {
		f := newFixture(t)
		f.sample(halfBusy, time.Hour)
		f.now = f.now.Add(time.Second)
		f.expect(f.reserve("first", `,"cpuCores":6`).ID, store.StateActive, "")
		f.expect(f.reserve("second", `,"cpuCores":6`).ID, store.StatePending, "")
	})
	t.Run("report received while the request waits for the write lock", func(t *testing.T) {
		f := newFixture(t)
		f.sample(halfBusy, 0)
		rec, _ := f.srv.cache.Get("linux-1")
		reg := f.srv.config().reg
		fleetAfterReport := func() []scorer.Host {
			f.now = f.now.Add(time.Second)
			f.srv.cache.Put(rec.Report)
			return f.srv.fleetWith(reg)()
		}
		req, err := store.ReservationRequest{IdempotencyKey: "first", BasePriority: 4, ResourceVector: scorer.ResourceVector{WorkloadKind: "test", CPUCores: 6}}.Normalize()
		if err != nil {
			t.Fatalf("Normalize: %v", err)
		}
		first, _, err := f.st.Reserve(context.Background(), req, f.srv.cfg.Now, fleetAfterReport, 1)
		if err != nil {
			t.Fatalf("Reserve: %v", err)
		}
		f.expect(first.ID, store.StateActive, "")
		f.expect(f.reserve("second", `,"cpuCores":6`).ID, store.StatePending, "")
	})
}

func TestSimulatorGrantsKeepTheirCapacityAcrossReports(t *testing.T) {
	f := newFixture(t)
	f.write("hosts.json", `{"version":1,"hosts":[{"host":"linux-1","alwaysOn":true,"weight":100,"os":"darwin","singleCore":1,"multiCore":1,
		"totalCpuCores":16,"totalMemGb":64,"capacityUnits":4,"heavyRunSlots":3}]}`)
	if err := f.srv.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	var first store.Reservation
	for i, want := range []store.State{store.StateActive, store.StateActive, store.StatePending} {
		f.now = f.now.Add(5 * time.Second)
		f.sample(idleSample+`,"simlock":{"maxRunning":2}`, 0)
		f.now = f.now.Add(time.Second)
		res := f.reserve(fmt.Sprintf("sim-%d", i), `,"needsSimulator":true`)
		f.expect(res.ID, want, "")
		if i == 0 {
			first = res
		}
		if want == store.StatePending {
			f.call("op", http.MethodPost, "/v1/assignments/"+first.AssignmentID+"/release", "", http.StatusOK, nil)
			f.expect(res.ID, store.StateActive, "")
		}
	}
}

func TestStartupGraceQueuesUntilTheFirstReport(t *testing.T) {
	f := newFixture(t)
	const cloud = `,"overflow":"cloud"`
	const retained = `,"retainedHost":"linux-1"`
	early := []store.Reservation{f.reserve("cloud", cloud), f.reserve("retained", retained)}
	f.reconcileAfter(StartupGraceWindow - time.Nanosecond)
	for _, res := range early {
		f.expect(res.ID, store.StatePending, "")
	}
	f.reconcileAfter(time.Nanosecond)
	f.expect(early[0].ID, store.StateOverflowed, "")
	f.expect(early[1].ID, store.StateFailed, "")

	f.restart()
	waiting := f.reserve("retained-2", retained)
	f.expect(waiting.ID, store.StatePending, "")
	f.report("boot-1")
	f.reconcileAfter(5 * time.Second)
	f.expect(waiting.ID, store.StateActive, "")
}

func TestOperatorHandlersUseTheAuthenticatedConfig(t *testing.T) {
	for name, tc := range map[string]struct {
		handler func(s *Server) func(http.ResponseWriter, *http.Request, liveConfig)
		body    string
		want    string
	}{
		"status": {func(s *Server) func(http.ResponseWriter, *http.Request, liveConfig) { return s.handleStatus }, "", `"host":"linux-1"`},
		"drain":  {func(s *Server) func(http.ResponseWriter, *http.Request, liveConfig) { return s.handleDrain }, "", `"drained":true`},
		"pick":   {func(s *Server) func(http.ResponseWriter, *http.Request, liveConfig) { return s.handlePick }, `{"workloadKind":"probe"}`, `"host":"linux-1"`},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.report("boot-1")
			f.write("hosts.json", `{"version":1,"hosts":[{"host":"linux-2","weight":0,"os":"linux"}]}`)
			reloadThenHandle := f.srv.operator(func(w http.ResponseWriter, r *http.Request, cfg liveConfig) {
				if err := f.srv.Reload(); err != nil {
					t.Errorf("Reload: %v", err)
				}
				tc.handler(f.srv)(w, r, cfg)
			})
			req := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(tc.body))
			req.SetPathValue("host", "linux-1")
			req.Header.Set("Authorization", "Bearer op")
			rec := httptest.NewRecorder()
			reloadThenHandle(rec, req)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), tc.want) {
				t.Errorf("got %d %s, want 200 with %s", rec.Code, rec.Body, tc.want)
			}
		})
	}
}

func TestDecisionsOutliveTheServerWriteTimeout(t *testing.T) {
	const writeTimeout = 50 * time.Millisecond
	f := newFixture(t)
	f.report("boot-1")
	f.reserve("job", "")
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * writeTimeout)
		f.srv.Handler().ServeHTTP(w, r)
	}))
	srv.Config.WriteTimeout = writeTimeout
	srv.Start()
	defer srv.Close()
	req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/decisions", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer op")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET decisions: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var got DecisionsResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil || len(got.Decisions) != 1 {
		t.Fatalf("got %+v err=%v, want one decision", got, err)
	}
}

func TestPickSeesCapacityHeldByPendingWork(t *testing.T) {
	f := newFixture(t)
	f.report("boot-1")
	f.reserve("running", `,"cpuCores":8`)
	f.expect(f.reserve("big", `,"cpuCores":12`).ID, store.StatePending, "")
	f.now = f.now.Add(time.Second)
	picked := f.pick()
	reserved := f.reserve("small", "")
	if picked.Outcome != scorer.OutcomeQueued || picked.Candidates[0].Status != scorer.StatusHeld || reserved.Outcome != picked.Outcome || reserved.Reason != picked.Reason {
		t.Fatalf("pick = %+v, reservation = %s (%s)", picked, reserved.Outcome, reserved.Reason)
	}
}

func TestDecisionsMatchTheStoredLog(t *testing.T) {
	f := newFixture(t)
	f.report("boot-1")
	for n := range 4 {
		for _, query := range []string{"", "?host=linux-1", "?workloadKind=none", "?limit=2"} {
			var got DecisionsResponse
			f.call("op", http.MethodGet, "/v1/decisions"+query, "", http.StatusOK, &got)
			want := map[string]int{"": n, "?host=linux-1": min(n, 3), "?workloadKind=none": 0, "?limit=2": min(n, 2)}[query]
			if got.Decisions == nil || len(got.Decisions) != want {
				t.Errorf("%q after %d requests: got %+v, want %d decisions", query, n, got.Decisions, want)
			}
		}
		f.reserve(fmt.Sprintf("job-%d", n), "")
	}
	f.call("op", http.MethodGet, "/v1/decisions?limit=0", "", http.StatusBadRequest, nil)
	if err := f.st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	f.call("op", http.MethodGet, "/v1/decisions", "", http.StatusInternalServerError, nil)
}

func TestWorkerlessLifecycles(t *testing.T) {
	f := newFixture(t)
	f.report("boot-1")
	heartbeat, t3 := f.reserve("heartbeat", ""), f.reserve("t3", `,"lifecycle":"t3-run-verified"`)
	if t3.ExpiresAt != nil || heartbeat.ExpiresAt == nil {
		t.Fatalf("expected only the heartbeat reservation to expire, got %v and %v", heartbeat.ExpiresAt, t3.ExpiresAt)
	}
	f.reconcileAfter(telemetry.SilentAfter)
	f.report("boot-2")
	f.expect(heartbeat.ID, store.StateUnknown, "")
	f.expect(t3.ID, store.StateActive, "")

	f.restart()
	f.report("boot-2")
	f.reconcileAfter(StartupGraceWindow)
	f.expect(heartbeat.ID, store.StateUnknown, "")
	if d := f.pick(); d.Outcome != scorer.OutcomeQueued {
		t.Fatalf("expected the host to be excluded, got %+v", d)
	}
	f.call("op", http.MethodPost, "/v1/assignments/"+heartbeat.AssignmentID+"/heartbeat", "", http.StatusOK, nil)
	f.expect(heartbeat.ID, store.StateActive, "")
	if d := f.pick(); d.Outcome != scorer.OutcomePlaced {
		t.Fatalf("expected the host to be eligible again, got %+v", d)
	}

	f.call("op", http.MethodPost, "/v1/assignments/"+t3.AssignmentID+"/heartbeat", "", http.StatusConflict, nil)
	f.reconcileAfter(24 * time.Hour)
	f.expect(t3.ID, store.StateActive, "")
	for _, res := range []store.Reservation{heartbeat, t3} {
		for range 2 {
			f.call("op", http.MethodPost, "/v1/assignments/"+res.AssignmentID+"/release", "", http.StatusOK, nil)
			f.expect(res.ID, store.StateReleased, "")
		}
	}
	f.call("op", http.MethodPost, "/v1/assignments/"+heartbeat.AssignmentID+"/heartbeat", "", http.StatusConflict, nil)
}

func TestDrainIsIdempotentAndUndrainDispatches(t *testing.T) {
	f := newFixture(t)
	f.report("boot-1")
	for range 2 {
		f.call("op", http.MethodPost, "/v1/hosts/linux-1/drain", `{"reason":"disk swap"}`, http.StatusOK, nil)
	}
	res := f.reserve("job", "")
	f.expect(res.ID, store.StatePending, "")
	for range 2 {
		f.call("op", http.MethodPost, "/v1/hosts/linux-1/undrain", "", http.StatusOK, nil)
		f.expect(res.ID, store.StateActive, "")
	}
	f.call("op", http.MethodPost, "/v1/hosts/nope/drain", "", http.StatusNotFound, nil)
}

func TestReloadKeepsPreviousConfigOnInvalidFile(t *testing.T) {
	f := newFixture(t)
	status := func(token string, want int) (hosts int) {
		var resp StatusResponse
		f.call(token, http.MethodGet, "/v1/status", "", want, &resp)
		return len(resp.Hosts)
	}
	oneHost := `{"version":1,"hosts":[{"host":"linux-1","weight":0,"os":"linux"}]}`

	f.write("hosts.json", oneHost)
	f.write("tokens.json", `{"operator":""}`)
	if err := f.srv.Reload(); err == nil {
		t.Fatal("expected invalid tokens to fail the reload")
	}
	if n := status("op", http.StatusOK); n != 2 {
		t.Fatalf("expected the previous registry, got %d hosts", n)
	}

	f.write("hosts.json", `{"version":1,"hosts":[]}`)
	f.write("tokens.json", `{"operator":"op-2"}`)
	if err := f.srv.Reload(); err == nil {
		t.Fatal("expected an invalid registry to fail the reload")
	}
	status("op-2", http.StatusUnauthorized)

	f.write("hosts.json", oneHost)
	if err := f.srv.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	status("op", http.StatusUnauthorized)
	if n := status("op-2", http.StatusOK); n != 1 {
		t.Fatalf("expected the new registry, got %d hosts", n)
	}
}
