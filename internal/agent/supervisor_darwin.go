//go:build darwin

package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/ericlitman/fleetinator/internal/telemetry"
	"github.com/google/uuid"
	"golang.org/x/sys/unix"
)

type launchd struct{ locks SlotLocks }

func bootDir(home string) (string, error) {
	out, err := exec.Command("sysctl", "-n", "kern.bootsessionuuid").Output()
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(out))
	if err := uuid.Validate(id); err != nil {
		return "", err
	}
	return filepath.Join(home, ".local", "state", "fleetinator", "ci", id), nil
}

func newSupervisor(home string) (*supervisor, error) {
	dir, err := bootDir(home)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	root := filepath.Dir(dir)
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() && e.Name() != filepath.Base(dir) && uuid.Validate(e.Name()) == nil {
			if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
				return nil, err
			}
		}
	}
	if err := exec.Command("launchctl", "print", fmt.Sprintf("gui/%d", os.Geteuid())).Run(); err != nil {
		return nil, fmt.Errorf("CI requires an active macOS desktop session: %w", err)
	}
	return &supervisor{bootID: filepath.Base(dir), dir: dir, slotBackend: launchd{NewSlotLocks(home)}}, nil
}

func (s *slot) unit() string {
	return fmt.Sprintf("gui/%d/com.mobilyze.fleetinator.ci-slot.%d", os.Geteuid(), s.SlotIndex)
}

func (s *slot) runnerDir() string {
	return fmt.Sprintf("%s/%d/runner", telemetry.CISlotsDir, s.SlotIndex)
}

func (launchd) claim(s *slot) error {
	s.InvocationID = s.WorkerID
	return removeStage(s.path("jit"))
}

func (l launchd) holder(index int) (*LeaseMeta, error) {
	f, err := os.Open(l.locks.path("ci-macos", index))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	err = unix.Flock(int(f.Fd()), unix.LOCK_SH|unix.LOCK_NB)
	if err == nil {
		return nil, nil
	}
	if !errors.Is(err, unix.EWOULDBLOCK) {
		return nil, err
	}
	var meta LeaseMeta
	if err := json.NewDecoder(f).Decode(&meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func (l launchd) available(s *slot) error {
	holder, err := l.holder(s.SlotIndex)
	if holder != nil {
		return errConflict
	}
	return err
}

func (launchd) start(s *slot, jit string) error {
	if err := s.write("jit", []byte(jit)); err != nil {
		return err
	}
	if err := exec.Command("launchctl", "kickstart", s.unit()).Run(); err != nil {
		return errors.Join(err, removeStage(s.path("jit")))
	}
	return nil
}

func (launchd) stop(s *slot) error {
	return exec.Command("launchctl", "kill", "SIGTERM", s.unit()).Run()
}

func (l launchd) inspect(s *slot) (telemetry.WorkerReport, error) {
	r := s.WorkerReport
	if _, err := os.Stat(s.path("jit")); err == nil {
		r.State = "transition"
		return r, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return r, err
	}
	holder, err := l.holder(s.SlotIndex)
	if err != nil {
		return r, err
	}
	if holder == nil {
		r.State = "exited"
		return r, nil
	}
	if holder.WorkerID != s.WorkerID || holder.LeaseID != s.LeaseID {
		return r, errConflict
	}
	_, err = os.Stat(filepath.Join(s.runnerDir(), ".fleetinator-pickup"))
	switch {
	case err == nil || s.State == "running":
		r.State = "running"
	case errors.Is(err, os.ErrNotExist):
		r.State = "idle"
	default:
		return r, err
	}
	return r, nil
}
