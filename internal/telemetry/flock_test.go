//go:build unix

package telemetry

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

func TestProbeHeavySlotsReportsHeldNumericSlotsAndErrors(t *testing.T) {
	dir := t.TempDir()
	for name, lock := range map[string]int{
		"1":                  0,
		"2":                  unix.LOCK_EX,
		"10":                 unix.LOCK_EX,
		"unfret-single-slot": unix.LOCK_EX,
	} {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("create slot %s: %v", name, err)
		}
		defer func() { _ = f.Close() }()
		if lock != 0 {
			if err := unix.Flock(int(f.Fd()), lock|unix.LOCK_NB); err != nil {
				t.Fatalf("flock slot %s: %v", name, err)
			}
		}
	}

	slots, err := ProbeHeavySlots(dir)
	if err != nil || !slices.Equal(slots, []int{2, 10}) {
		t.Fatalf("expected held slots [2 10], got %v err=%v", slots, err)
	}

	if slots, err := ProbeHeavySlots(filepath.Join(dir, "missing")); err != nil || slots != nil {
		t.Fatalf("expected no slots for a missing directory, got %v err=%v", slots, err)
	}
	if err := os.Symlink("3", filepath.Join(dir, "3")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := ProbeHeavySlots(dir); err == nil {
		t.Fatal("expected an unreadable slot to be reported")
	}
}
