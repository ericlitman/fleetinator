//go:build unix

package agent

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSlotLockExclusionAndReuse(t *testing.T) {
	home := t.TempDir()
	locks := NewSlotLocks(home)
	meta := LeaseMeta{LeaseID: "lease-1", WorkerID: "wrk-1"}
	held, err := locks.Acquire("ci-linux", 1, meta)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	file := filepath.Join(home, ".local", "state", "fleetinator", "slot-locks", "ci-linux-1.lock")
	info, err := os.Stat(file)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("expected a 0600 lock file, got %v err=%v", info, err)
	}
	if raw, err := os.ReadFile(file); err != nil || string(raw) != `{"leaseId":"lease-1","workerId":"wrk-1"}` {
		t.Fatalf("unexpected lock content %q err=%v", raw, err)
	}

	var locked *SlotLockedError
	if _, err := locks.Acquire("ci-linux", 1, meta); !errors.As(err, &locked) || locked.SlotKind != "ci-linux" || locked.Index != 1 {
		t.Fatalf("expected a SlotLockedError, got %v", err)
	}
	other, err := locks.Acquire("ci-linux", 2, meta)
	if err != nil {
		t.Fatalf("Acquire another slot: %v", err)
	}
	if err := errors.Join(held.Release(), other.Release()); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if held, err = locks.Acquire("ci-linux", 1, LeaseMeta{}); err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
	if err := held.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if after, err := os.Stat(file); err != nil || !os.SameFile(info, after) {
		t.Fatalf("expected the lock file to be kept, err=%v", err)
	}

	for _, kind := range []string{"", "../ci", "ci/linux", "CI", "ci.linux", "ci-"} {
		if _, err := locks.Acquire(kind, 1, meta); err == nil {
			t.Errorf("expected slot kind %q to be rejected", kind)
		}
	}
	if _, err := locks.Acquire("ci-linux", 0, meta); err == nil {
		t.Error("expected slot index 0 to be rejected")
	}
}
