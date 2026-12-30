package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestActiveWorkerSlotUniqueIndexAndBackupRestore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fleetinator.db")

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := time.Now().UTC()
	if err := st.InsertReservation(ctx, Reservation{
		ID:        "res-1",
		Host:      "mac-1",
		Pool:      "scaleset:mobilyze-macos",
		Resources: ResourceVector{CPUCores: 4, MemGB: 16, SlotKind: "ci-macos"},
		State:     ReservationActive,
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("InsertReservation: %v", err)
	}

	w1 := Worker{
		ID:            "wrk-1",
		ReservationID: "res-1",
		Host:          "mac-1",
		SlotKind:      "ci-macos",
		SlotIndex:     1,
		SlotName:      "mac-1-slot-1",
		RunnerName:    "mac-1-slot-1-a1",
		BootID:        "boot-1",
		State:         WorkerRunning,
		StartedAt:     now,
		LastSeenAt:    now,
	}
	if err := st.InsertWorker(ctx, w1); err != nil {
		t.Fatalf("InsertWorker w1: %v", err)
	}

	wDup := w1
	wDup.ID = "wrk-2"
	wDup.State = WorkerUnknown
	if err := st.InsertWorker(ctx, wDup); err == nil {
		t.Fatal("expected partial unique index to reject second active/unknown worker on same slot")
	}

	wExited := w1
	wExited.ID = "wrk-exited"
	wExited.State = WorkerExited
	if err := st.InsertWorker(ctx, wExited); err != nil {
		t.Fatalf("expected exited worker on same slot to be allowed, got: %v", err)
	}

	if err := st.InsertAssignment(ctx, Assignment{
		ID:             "asgn-1",
		IdempotencyKey: "ci:1:uuid-1",
		Kind:           KindCI,
		Caller:         "scaleset",
		OwnerID:        "1:uuid-1",
		Host:           "mac-1",
		ReservationID:  "res-1",
		WorkerID:       "wrk-1",
		Priority:       2,
		Lifecycle:      "worker-exit",
		State:          "active",
		CreatedAt:      now,
		HeartbeatAt:    now,
	}); err != nil {
		t.Fatalf("InsertAssignment: %v", err)
	}

	backupPath := filepath.Join(dir, "backup", "fleetinator-backup.db")
	if err := st.Backup(ctx, backupPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}

	counts, err := VerifyBackup(ctx, backupPath)
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if counts.ActiveReservations != 1 || counts.ActiveWorkers != 1 || counts.ActiveAssignments != 1 {
		t.Fatalf("unexpected backup counts: %+v", counts)
	}
}
