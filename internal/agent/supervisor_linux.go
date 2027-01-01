package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/telemetry"
	"golang.org/x/sys/unix"
)

const runtimeDir = "/run/fleetinator-ci"

type slot struct {
	telemetry.WorkerReport
	lock *SlotLock
}

func (s *slot) path(ext string) string {
	return fmt.Sprintf("%s/slot-%d.%s", runtimeDir, s.SlotIndex, ext)
}

func (s *slot) unit() string {
	return fmt.Sprintf("fleetinator-ci-slot@%d.service", s.SlotIndex)
}

func (s *slot) save() error {
	data, err := json.Marshal(s.WorkerReport)
	if err != nil {
		return err
	}
	if err := os.WriteFile(s.path("tmp"), data, 0600); err != nil {
		return err
	}
	return os.Rename(s.path("tmp"), s.path("json"))
}

type supervisor struct {
	mu     sync.Mutex
	bootID string
	locks  SlotLocks
	slots  map[int]*slot
}

func (a *Agent) supervise(ctx context.Context) (http.Handler, error) {
	var st unix.Stat_t
	if err := unix.Lstat(runtimeDir, &st); err != nil {
		return nil, err
	}
	if st.Mode&(unix.S_IFMT|0777) != unix.S_IFDIR|0700 || st.Uid != uint32(os.Geteuid()) {
		return nil, errors.New("CI runtime directory requires agent ownership and mode 0700")
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return nil, err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	m := supervisor{bootID: strings.TrimSpace(string(boot)), locks: NewSlotLocks(home), slots: make(map[int]*slot)}
	files, err := os.ReadDir(runtimeDir)
	if err != nil {
		return nil, err
	}
	for _, file := range files {
		if !strings.HasSuffix(file.Name(), ".json") {
			continue
		}
		path := filepath.Join(runtimeDir, file.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var s slot
		if json.Unmarshal(data, &s.WorkerReport) != nil || s.Host != a.cfg.Host || s.BootID != m.bootID || s.path("json") != path || !workerID.MatchString(s.WorkerID) {
			return nil, fmt.Errorf("invalid slot record %s", path)
		}
		if err := m.claim(&s); err != nil {
			return nil, err
		}
	}
	dirs, err := os.ReadDir(telemetry.CISlotsDir)
	if err != nil {
		return nil, err
	}
	for _, dir := range dirs {
		index, err := strconv.Atoi(dir.Name())
		if err != nil || index < 1 || !dir.IsDir() || m.slots[index] != nil {
			continue
		}
		var s slot
		s.SlotIndex = index
		if err := s.available(); err != nil {
			return nil, fmt.Errorf("untracked unit %s: %w", s.unit(), err)
		}
	}
	a.workers = func(ctx context.Context) []telemetry.WorkerReport {
		m.mu.Lock()
		reports := make([]telemetry.WorkerReport, 0, len(m.slots))
		for _, s := range m.slots {
			report, err := s.refresh()
			if err != nil {
				a.log.Warn("cannot inspect unit", "unit", s.unit(), "err", err)
				continue
			}
			reports = append(reports, report)
		}
		m.mu.Unlock()
		for _, r := range reports {
			if r.State == "exited" {
				if err := a.confirmExit(ctx, r.WorkerID); err != nil {
					a.log.Warn("confirm exit failed", "worker", r.WorkerID, "err", err)
				} else if err := m.forget(r); err != nil {
					a.log.Error("release slot failed", "worker", r.WorkerID, "err", err)
				}
			}
		}
		return reports
	}
	a.workers(ctx)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /agent/v1/workers/spawn", a.handleWorker(m.action("spawn")))
	mux.HandleFunc("POST /agent/v1/workers/{id}/fence", a.handleWorker(m.action("fence")))
	mux.HandleFunc("GET /agent/v1/workers/{id}", a.handleWorker(m.action("inspect")))
	mux.HandleFunc("POST /agent/v1/workers/{id}/reap", a.handleWorker(m.action("reap")))
	return mux, nil
}

func (a *Agent) confirmExit(ctx context.Context, id string) error {
	url, err := auth.BuildAuthenticatedEndpointURL(a.cfg.ServerURL, "v1", "workers", id, "confirm-exit")
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.cfg.Token)
	resp, err := a.client.Do(req)
	if err != nil {
		return errors.New(auth.SanitizeError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("confirm-exit returned %d", resp.StatusCode)
	}
	return nil
}

func (m *supervisor) claim(s *slot) error {
	lock, err := m.locks.Acquire("ci-linux", s.SlotIndex, LeaseMeta{LeaseID: s.LeaseID, WorkerID: s.WorkerID})
	if err != nil {
		return err
	}
	s.lock = lock
	m.slots[s.SlotIndex] = s
	return nil
}

func fencePath(id string) string { return filepath.Join(runtimeDir, id+".fence") }

func (m *supervisor) forget(r telemetry.WorkerReport) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.slots[r.SlotIndex]
	if s == nil || s.WorkerIdentity != r.WorkerIdentity {
		return errConflict
	}
	if err := os.Rename(s.path("json"), fencePath(r.WorkerID)); err != nil {
		return err
	}
	delete(m.slots, s.SlotIndex)
	return s.lock.Release()
}

func (m *supervisor) action(op string) workerAction {
	return func(r telemetry.WorkerReport, jit string) (telemetry.WorkerReport, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if r.BootID != m.bootID {
			return r, errConflict
		}
		for _, s := range m.slots {
			if s.WorkerID != r.WorkerID {
				continue
			}
			if s.WorkerIdentity != r.WorkerIdentity {
				return r, errConflict
			}
			status, err := s.inspect()
			if op == "spawn" || op == "fence" {
				return status, err
			}
			if err != nil {
				return r, err
			}
			if r.InvocationID == "" || status.InvocationID != r.InvocationID {
				return r, errConflict
			}
			if op == "reap" {
				if status.State != "idle" {
					return r, errConflict
				}
				if err := s.control("stop"); err != nil {
					return r, err
				}
				status.State = "cleaning"
			}
			return status, nil
		}
		if op == "fence" {
			if err := os.WriteFile(fencePath(r.WorkerID), nil, 0600); err != nil {
				return r, err
			}
			if m.slots[r.SlotIndex] == nil {
				s := slot{WorkerReport: r}
				if err := s.available(); err != nil {
					return r, err
				}
			}
			r.State = "absent"
			return r, nil
		}
		if op != "spawn" || m.slots[r.SlotIndex] != nil {
			return r, errConflict
		}
		if _, err := os.Stat(fencePath(r.WorkerID)); !errors.Is(err, os.ErrNotExist) {
			return r, errConflict
		}
		s := &slot{WorkerReport: r}
		if err := m.claim(s); err != nil {
			return r, err
		}
		if err := s.prepare(); err != nil {
			delete(m.slots, r.SlotIndex)
			return r, errors.Join(err, s.lock.Release())
		}
		if err := s.stage(jit); err != nil {
			return r, err
		}
		if err := s.control("start"); err != nil {
			return r, err
		}
		return s.refresh()
	}
}

func (s *slot) control(action string) error {
	return exec.Command("sudo", "-n", "/usr/bin/systemctl", action, "--no-block", s.unit()).Run()
}

func (s *slot) available() error {
	unit, err := s.show()
	if err != nil {
		return err
	}
	if !unit.stopped() || !s.empty() {
		return errConflict
	}
	return nil
}

func (s *slot) prepare() error {
	if err := s.available(); err != nil {
		return err
	}
	s.State = "starting"
	return s.save()
}

func (s *slot) stage(jit string) error {
	env := fmt.Sprintf("CI_SLOT_NAME=%s-slot-%d\nCI_WORKER_ID=%s\n", s.Host, s.SlotIndex, s.WorkerID)
	if err := os.WriteFile(s.path("env"), []byte(env), 0600); err != nil {
		return err
	}
	return os.WriteFile(s.path("jit"), []byte(jit), 0600)
}

type unitProperties map[string]string

func (u unitProperties) stopped() bool {
	return u["Job"] == "" && (u["ActiveState"] == "inactive" || u["ActiveState"] == "failed")
}

func (s *slot) show() (unitProperties, error) {
	out, err := exec.Command("systemctl", "show", "--property=LoadState,ActiveState,SubState,InvocationID,Job,ControlGroup", s.unit()).Output()
	if err != nil {
		return nil, err
	}
	u := make(unitProperties)
	for line := range strings.Lines(string(out)) {
		key, value, _ := strings.Cut(strings.TrimSpace(line), "=")
		u[key] = value
	}
	if u["LoadState"] != "loaded" {
		return nil, errConflict
	}
	return u, nil
}

func (s *slot) group() string {
	return "/ci.slice/ci-runners.slice/" + s.unit()
}

func (s *slot) empty() bool {
	data, err := os.ReadFile("/sys/fs/cgroup" + s.group() + "/cgroup.events")
	return errors.Is(err, os.ErrNotExist) || err == nil && strings.Contains("\n"+string(data), "\npopulated 0\n")
}

func (s *slot) busy() (bool, error) {
	root := "/sys/fs/cgroup" + s.group()
	var listener, worker bool
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(filepath.Join(path, "cgroup.procs"))
		if err != nil {
			return err
		}
		for _, pid := range strings.Fields(string(data)) {
			comm, err := os.ReadFile("/proc/" + pid + "/comm")
			if err != nil {
				return err
			}
			switch strings.TrimSpace(string(comm)) {
			case "Runner.Worker":
				worker = true
			case "Runner.Listener":
				listener = true
			}
		}
		return nil
	})
	if err == nil && !listener && !worker {
		err = errConflict
	}
	return worker, err
}

func removeStage(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s *slot) inspect() (telemetry.WorkerReport, error) {
	r := s.WorkerReport
	u, err := s.show()
	if err != nil {
		return r, err
	}
	inv := u["InvocationID"]
	if inv != "" && r.InvocationID != "" && inv != r.InvocationID {
		return r, errConflict
	}
	dir := fmt.Sprintf("%s/%d/runner/", telemetry.CISlotsDir, s.SlotIndex)
	switch {
	case u.stopped() && s.empty():
		data, err := os.ReadFile(dir + ".fleetinator-clean")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return r, err
		}
		id, cleaned, _ := strings.Cut(strings.TrimSpace(string(data)), " ")
		if id == r.WorkerID && cleaned != "" {
			if (r.InvocationID != "" && r.InvocationID != cleaned) || (inv != "" && inv != cleaned) {
				return r, errConflict
			}
			r.InvocationID = cleaned
		} else if r.InvocationID != "" || inv != "" || u["ActiveState"] == "failed" {
			return r, errConflict
		}
		r.State = "exited"
	case u["ActiveState"] == "active" && u["SubState"] == "running" && inv != "" && u["Job"] == "" && u["ControlGroup"] == s.group():
		r.InvocationID = inv
		busy, err := s.busy()
		if err != nil {
			return r, err
		}
		_, markerErr := os.Stat(dir + ".fleetinator-pickup")
		if markerErr != nil && !errors.Is(markerErr, os.ErrNotExist) {
			return r, markerErr
		}
		if busy || markerErr == nil || r.State == "running" {
			r.State = "running"
		} else {
			r.State = "idle"
		}
	default:
		r.State = "transition"
		return r, nil
	}
	return r, nil
}

func (s *slot) refresh() (telemetry.WorkerReport, error) {
	r, err := s.inspect()
	if err != nil || r.State == "transition" {
		return r, err
	}
	if r.State == "exited" {
		if err := removeStage(s.path("env")); err != nil {
			return r, err
		}
	}
	if r != s.WorkerReport {
		prev := s.WorkerReport
		s.WorkerReport = r
		if err := s.save(); err != nil {
			s.WorkerReport = prev
			return r, err
		}
	}
	return r, removeStage(s.path("jit"))
}
