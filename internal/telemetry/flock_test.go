//go:build unix

package telemetry

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

func TestProbeHeavySlotsReadsHeldSlotMetadata(t *testing.T) {
	dir := t.TempDir()
	hold := func(name, content string) {
		t.Helper()
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("create slot %s: %v", name, err)
		}
		t.Cleanup(func() { _ = f.Close() })
		if _, err := f.WriteString(content); err != nil {
			t.Fatalf("write slot %s: %v", name, err)
		}
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			t.Fatalf("flock slot %s: %v", name, err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "1"), []byte("finished since 2026-12-31T00:00:00Z"), 0600); err != nil {
		t.Fatalf("write free slot: %v", err)
	}
	hold("unfret-single-slot", "")
	hold("10", `{"pid":42,"label":"Gate MOB-1","leaseId":"lease-1","cwd":"/w/tree"}`+"\n")
	hold("2", "build since launch since 2026-12-31T00:00:00Z")
	hold("3", `{"pid":42,"label":"cut`)
	hold("4", `{"pid":42,"label":"x"} trailing`)
	hold("5", `{"label":"no pid"}`)
	hold("6", "")

	want := []SlotHolder{
		{Slot: 2, Label: "build since launch", Legacy: true},
		{Slot: 3, Malformed: true},
		{Slot: 4, Malformed: true},
		{Slot: 5, Malformed: true},
		{Slot: 6, Legacy: true},
		{Slot: 10, PID: 42, Label: "Gate MOB-1", LeaseID: "lease-1", CWD: "/w/tree"},
	}
	if got, err := ProbeHeavySlots(dir); err != nil || !slices.Equal(got, want) {
		t.Fatalf("expected holders %+v, got %+v err=%v", want, got, err)
	}

	if holders, err := ProbeHeavySlots(filepath.Join(dir, "missing")); err != nil || holders != nil {
		t.Fatalf("expected no holders for a missing directory, got %v err=%v", holders, err)
	}
	if err := os.Symlink("7", filepath.Join(dir, "7")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := ProbeHeavySlots(dir); err == nil {
		t.Fatal("expected an unreadable slot to be reported")
	}
}
