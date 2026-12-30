//go:build unix

package telemetry

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestProbeHeavySlotsRealFlockAndIgnoresUnfretSingleSlot(t *testing.T) {
	dir := t.TempDir()

	unlockedPath := filepath.Join(dir, "1")
	if err := os.WriteFile(unlockedPath, []byte("stale label since 2026-12-27"), 0600); err != nil {
		t.Fatalf("write unlocked slot: %v", err)
	}

	lockedPath := filepath.Join(dir, "2")
	f, err := os.OpenFile(lockedPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0600)
	if err != nil {
		t.Fatalf("open slot 2: %v", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString(`{"pid":4242,"label":"Gate test","leaseId":"asgn-99","cwd":"/tmp/wt"}`); err != nil {
		t.Fatalf("write slot 2: %v", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("flock slot 2: %v", err)
	}
	defer func() { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN) }()

	unfretPath := filepath.Join(dir, "unfret-single-slot")
	uf, err := os.OpenFile(unfretPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0600)
	if err != nil {
		t.Fatalf("open unfret slot: %v", err)
	}
	defer func() { _ = uf.Close() }()
	if err := unix.Flock(int(uf.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("flock unfret slot: %v", err)
	}
	defer func() { _ = unix.Flock(int(uf.Fd()), unix.LOCK_UN) }()

	holders, err := ProbeHeavySlots(dir)
	if err != nil {
		t.Fatalf("ProbeHeavySlots: %v", err)
	}
	if len(holders) != 1 {
		t.Fatalf("expected exactly 1 held numeric slot, got %+v", holders)
	}
	if holders[0].Slot != 2 || holders[0].LeaseID != "asgn-99" || holders[0].WorktreePath != "/tmp/wt" || holders[0].PID != 4242 {
		t.Fatalf("unexpected holder: %+v", holders[0])
	}
}
