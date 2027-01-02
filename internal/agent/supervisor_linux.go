//go:build linux

package agent

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/ericlitman/fleetinator/internal/telemetry"
	"golang.org/x/sys/unix"
)

type systemd struct{ locks SlotLocks }

func newSupervisor(home string) (*supervisor, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return nil, err
	}
	return &supervisor{bootID: strings.TrimSpace(string(boot)), dir: "/run/fleetinator-ci", slotBackend: systemd{NewSlotLocks(home)}}, nil
}

func (s *slot) unit() string {
	return fmt.Sprintf("fleetinator-ci-slot@%d.service", s.SlotIndex)
}

func (m systemd) claim(s *slot) error {
	lock, err := m.locks.Acquire("ci-linux", s.SlotIndex, LeaseMeta{LeaseID: s.LeaseID, WorkerID: s.WorkerID})
	if err != nil {
		return err
	}
	s.lock = lock
	return nil
}

func (s *slot) control(action string) error {
	return exec.Command("sudo", "-n", "/usr/bin/systemctl", action, "--no-block", s.unit()).Run()
}

func (systemd) available(s *slot) error {
	unit, err := s.show()
	if err != nil {
		return err
	}
	if !unit.stopped() || !s.empty() {
		return errConflict
	}
	return nil
}

func (systemd) stop(s *slot) error { return s.control("stop") }

func (systemd) start(s *slot, jit string) error {
	env := fmt.Sprintf("CI_SLOT_NAME=%s-slot-%d\n", s.Host, s.SlotIndex)
	if err := os.WriteFile(s.path("env"), []byte(env), 0600); err != nil {
		return err
	}
	if err := os.WriteFile(s.path("jit"), []byte(jit), 0600); err != nil {
		return err
	}
	return s.control("start")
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

func (s *slot) processes() (listener, worker bool, err error) {
	root := "/sys/fs/cgroup" + s.group()
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(filepath.Join(path, "cgroup.procs"))
		if err != nil {
			return err
		}
		for _, pid := range strings.Fields(string(data)) {
			comm, err := os.ReadFile("/proc/" + pid + "/comm")
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
				continue
			}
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
	return listener, worker, err
}

func (systemd) inspect(s *slot) (telemetry.WorkerReport, error) {
	r := s.WorkerReport
	u, err := s.show()
	if err != nil {
		return r, err
	}
	inv := u["InvocationID"]
	if inv != "" && r.InvocationID != "" && inv != r.InvocationID {
		return r, errConflict
	}
	switch {
	case u.stopped() && s.empty():
		r.State = "exited"
	case u["ActiveState"] == "active" && u["SubState"] == "running" && inv != "" && u["Job"] == "" && u["ControlGroup"] == s.group():
		r.InvocationID = inv
		listener, worker, err := s.processes()
		if err != nil {
			return r, err
		}
		_, markerErr := os.Stat(fmt.Sprintf("%s/%d/runner/.fleetinator-pickup", telemetry.CISlotsDir, s.SlotIndex))
		if markerErr != nil && !errors.Is(markerErr, os.ErrNotExist) {
			return r, markerErr
		}
		switch {
		case worker || markerErr == nil || r.State == "running":
			r.State = "running"
		case listener:
			r.State = "idle"
		default:
			r.State = "transition"
		}
	default:
		r.State = "transition"
		return r, nil
	}
	return r, nil
}
