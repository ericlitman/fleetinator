//go:build linux || darwin

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/telemetry"
	"golang.org/x/sys/unix"
)

type slotBackend interface {
	claim(*slot) error
	available(*slot) error
	start(*slot, string) error
	stop(*slot) error
	inspect(*slot) (telemetry.WorkerReport, error)
}

type slot struct {
	telemetry.WorkerReport
	dir  string
	lock *SlotLock
}

func (s *slot) path(ext string) string {
	return fmt.Sprintf("%s/slot-%d.%s", s.dir, s.SlotIndex, ext)
}

func (s *slot) save() error {
	data, err := json.Marshal(s.WorkerReport)
	if err != nil {
		return err
	}
	return s.write("json", data)
}

func (s *slot) write(ext string, data []byte) error {
	if err := os.WriteFile(s.path("tmp"), data, 0600); err != nil {
		return err
	}
	return os.Rename(s.path("tmp"), s.path(ext))
}

type supervisor struct {
	mu     sync.Mutex
	bootID string
	dir    string
	slotBackend
	slots map[int]*slot
}

func checkRuntimeDir(dir string) error {
	var st unix.Stat_t
	if err := unix.Lstat(dir, &st); err != nil {
		return err
	}
	if st.Mode&(unix.S_IFMT|0777) != unix.S_IFDIR|0700 || st.Uid != uint32(os.Geteuid()) {
		return errors.New("CI runtime directory requires agent ownership and mode 0700")
	}
	return nil
}

func (a *Agent) supervise(ctx context.Context) (http.Handler, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	m, err := newSupervisor(home)
	if err != nil {
		return nil, err
	}
	m.slots = make(map[int]*slot)
	if err := checkRuntimeDir(m.dir); err != nil {
		return nil, err
	}
	files, err := os.ReadDir(m.dir)
	if err != nil {
		return nil, err
	}
	for _, file := range files {
		if !strings.HasSuffix(file.Name(), ".json") {
			continue
		}
		path := filepath.Join(m.dir, file.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		s := slot{dir: m.dir}
		if json.Unmarshal(data, &s.WorkerReport) != nil || s.Host != a.cfg.Host || s.BootID != m.bootID || s.path("json") != path || !workerID.MatchString(s.WorkerID) {
			return nil, fmt.Errorf("invalid slot record %s", path)
		}
		if err := m.claim(&s); err != nil {
			return nil, err
		}
		m.slots[s.SlotIndex] = &s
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
		s := slot{dir: m.dir}
		s.SlotIndex = index
		if err := m.available(&s); err != nil {
			return nil, fmt.Errorf("untracked unit %s: %w", s.unit(), err)
		}
	}
	a.workers = func(ctx context.Context) []telemetry.WorkerReport {
		m.mu.Lock()
		reports := make([]telemetry.WorkerReport, 0, len(m.slots))
		for _, s := range m.slots {
			report, err := m.refresh(s)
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
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("confirm-exit returned %d", resp.StatusCode)
	}
	return nil
}

func (s *slot) release() error {
	if s.lock == nil {
		return nil
	}
	return s.lock.Release()
}

func (m *supervisor) fencePath(id string) string { return filepath.Join(m.dir, id+".fence") }

func (m *supervisor) forget(r telemetry.WorkerReport) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.slots[r.SlotIndex]
	if s == nil || s.WorkerIdentity != r.WorkerIdentity {
		return errConflict
	}
	if err := os.Rename(s.path("json"), m.fencePath(r.WorkerID)); err != nil {
		return err
	}
	delete(m.slots, s.SlotIndex)
	return s.release()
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
			status, err := m.inspect(s)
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
				if err := m.stop(s); err != nil {
					return r, err
				}
				status.State = "cleaning"
			}
			return status, nil
		}
		if op == "fence" {
			if err := os.WriteFile(m.fencePath(r.WorkerID), nil, 0600); err != nil {
				return r, err
			}
			if m.slots[r.SlotIndex] == nil {
				s := slot{WorkerReport: r, dir: m.dir}
				if err := m.available(&s); err != nil {
					return r, err
				}
			}
			r.State = "absent"
			return r, nil
		}
		if op != "spawn" || m.slots[r.SlotIndex] != nil {
			return r, errConflict
		}
		if _, err := os.Stat(m.fencePath(r.WorkerID)); !errors.Is(err, os.ErrNotExist) {
			return r, errConflict
		}
		s := &slot{WorkerReport: r, dir: m.dir}
		if err := m.claim(s); err != nil {
			return r, err
		}
		if err := m.available(s); err != nil {
			return r, errors.Join(err, s.release())
		}
		s.State = "starting"
		if err := s.save(); err != nil {
			return r, errors.Join(err, s.release())
		}
		m.slots[s.SlotIndex] = s
		if err := m.start(s, jit); err != nil {
			return r, err
		}
		return m.refresh(s)
	}
}

func removeStage(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (m *supervisor) refresh(s *slot) (telemetry.WorkerReport, error) {
	r, err := m.inspect(s)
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
