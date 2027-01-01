//go:build unix

package agent

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

type SpawnRequest struct {
	telemetry.WorkerIdentity
	JITConfig string `json:"jitConfig"`
}

var workerID = regexp.MustCompile(`^wrk_[a-z0-9]+$`)

var errConflict = errors.New("worker ownership or state conflict")

type workerAction func(telemetry.WorkerReport, string) (telemetry.WorkerReport, error)

func (a *Agent) handleWorker(action workerAction) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := auth.BearerToken(r)
		if !ok || !auth.ConstantTimeEqual(token, a.cfg.Token) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var worker telemetry.WorkerReport
		var jit string
		id := r.PathValue("id")
		if r.Method == http.MethodGet {
			q := r.URL.Query()
			worker.WorkerID, worker.LeaseID = id, q.Get("leaseId")
			worker.Host, worker.BootID = q.Get("host"), q.Get("bootId")
			worker.SlotIndex, _ = strconv.Atoi(q.Get("slotIndex"))
			worker.InvocationID = q.Get("invocationId")
		} else {
			dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
			dec.DisallowUnknownFields()
			var spawn SpawnRequest
			var body any = &worker
			if id == "" {
				body = &spawn
			}
			if dec.Decode(body) != nil || dec.Decode(new(any)) != io.EOF {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if id == "" {
				worker.WorkerIdentity, jit = spawn.WorkerIdentity, spawn.JITConfig
				id = worker.WorkerID
				if jit == "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
			}
		}
		if worker.Host != a.cfg.Host || worker.WorkerID != id || !workerID.MatchString(id) || worker.LeaseID == "" || worker.SlotIndex < 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		report, err := action(worker, jit)
		switch {
		case errors.Is(err, errConflict):
			w.WriteHeader(http.StatusConflict)
		case err != nil:
			a.log.Error("worker operation failed", "worker", id, "err", err)
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(report)
		}
	}
}
