package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

func (f *fixture) report(bootID string) {
	f.t.Helper()
	f.call("tok-1", http.MethodPost, "/v1/telemetry/linux-1", `{"host":"linux-1","bootId":"`+bootID+`","sampledAt":"2026-12-31T12:00:00Z",
		"cpuUsedPercent":0,"memAvailRatio":1,"memAvailGb":32,"disks":[{"path":"/","freeGb":100}]}`, http.StatusAccepted, nil)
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
	if err := f.srv.Reconcile(context.Background()); err != nil {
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
			f.call("op", http.MethodPost, "/v1/assignments/"+res.AssignmentID+"/release", "", http.StatusOK, nil)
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
	f.expect(f.reserve("next", ciSlot).ID, store.StatePending, "")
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
