//go:build darwin

package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
)

func RunCISlot(index int) (err error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	dir, err := bootDir(home)
	if err != nil {
		return err
	}
	if err := checkRuntimeDir(dir); err != nil {
		return err
	}
	s := slot{dir: dir}
	s.SlotIndex = index
	data, err := os.ReadFile(s.path("json"))
	if err != nil {
		return err
	}
	if json.Unmarshal(data, &s.WorkerReport) != nil || s.SlotIndex != index || s.BootID != filepath.Base(dir) || s.InvocationID != s.WorkerID || !workerID.MatchString(s.WorkerID) || s.LeaseID == "" {
		return errConflict
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, os.Interrupt)
	defer signal.Stop(signals)
	lock, err := NewSlotLocks(home).Acquire("ci-macos", index, LeaseMeta{LeaseID: s.LeaseID, WorkerID: s.WorkerID})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Release()) }()
	jit, err := os.ReadFile(s.path("jit"))
	if err != nil {
		return err
	}
	if err := os.Remove(s.path("jit")); err != nil {
		return err
	}
	name := fmt.Sprintf("%s-slot-%d", s.Host, index)
	env := append(os.Environ(), "CI_SLOT_NAME="+name, "CI_RUNNER_NAME="+name, "LANG=en_US.UTF-8")
	clean := func() error {
		cmd := exec.Command("/Volumes/CI/fleetinator/sim-clean.sh")
		cmd.Env, cmd.Stdout, cmd.Stderr = env, os.Stdout, os.Stderr
		err := cmd.Run()
		for _, file := range []string{".runner", ".credentials", ".credentials_rsaparams", ".fleetinator-pickup", "_diag"} {
			err = errors.Join(err, os.RemoveAll(filepath.Join(s.runnerDir(), file)))
		}
		return err
	}
	if err := clean(); err != nil {
		return fmt.Errorf("slot cleanup before run: %w", err)
	}
	defer func() {
		if cleanErr := clean(); cleanErr != nil {
			slog.Warn("slot cleanup after run failed", "err", cleanErr)
			err = errors.Join(err, cleanErr)
		}
	}()
	return s.listen(env, jit, signals)
}

func (s *slot) listen(env []string, jit []byte, signals <-chan os.Signal) error {
	listener := exec.Command("./bin/Runner.Listener", "run")
	listener.Dir, listener.Stdout, listener.Stderr = s.runnerDir(), os.Stdout, os.Stderr
	listener.Env = append(env, "ACTIONS_RUNNER_INPUT_JITCONFIG="+string(jit), "ACTIONS_RUNNER_HOOK_JOB_STARTED=/Volumes/CI/fleetinator/fleetinator-ci-pickup.sh")
	if err := listener.Start(); err != nil {
		return err
	}
	awake := exec.Command("caffeinate", "-s", "-w", strconv.Itoa(listener.Process.Pid))
	if err := awake.Start(); err != nil {
		slog.Warn("caffeinate failed", "err", err)
	} else {
		defer func() { _ = awake.Wait() }()
	}
	done := make(chan error, 1)
	go func() { done <- listener.Wait() }()
	for {
		select {
		case sig := <-signals:
			_ = listener.Process.Signal(sig)
		case err := <-done:
			return err
		}
	}
}
