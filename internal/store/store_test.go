package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestActiveWorkerSlotUniqueIndexAndBackupRestore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	existingDir := filepath.Join(dir, "shared")
	if err := os.MkdirAll(existingDir, 0755); err != nil {
		t.Fatalf("mkdir shared: %v", err)
	}
	if err := os.Chmod(existingDir, 0755); err != nil {
		t.Fatalf("chmod shared: %v", err)
	}
	sharedDB := filepath.Join(existingDir, "shared.db")
	sharedSt, err := Open(ctx, sharedDB)
	if err != nil {
		t.Fatalf("Open shared: %v", err)
	}
	_ = sharedSt.Close()
	if info, err := os.Stat(existingDir); err != nil || info.Mode().Perm() != 0755 {
		t.Fatalf("expected existing parent dir mode 0755 preserved, got %04o err=%v", info.Mode().Perm(), err)
	}

	dbPath := filepath.Join(dir, "state", "fleetinator.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	if info, err := os.Stat(filepath.Dir(dbPath)); err != nil || info.Mode().Perm() != 0700 {
		t.Fatalf("expected newly created state dir mode 0700, got %04o err=%v", info.Mode().Perm(), err)
	}
	if info, err := os.Stat(dbPath); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("expected db file mode 0600, got %04o err=%v", info.Mode().Perm(), err)
	}
	var syncMode int
	if err := st.db.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&syncMode); err != nil {
		t.Fatalf("query synchronous pragma: %v", err)
	}
	if syncMode != 2 {
		t.Fatalf("expected PRAGMA synchronous=FULL (2), got %d", syncMode)
	}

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

	for _, forbidden := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if _, err := st.Backup(ctx, forbidden, true); err == nil {
			t.Fatalf("expected Backup to reject overwriting %s", forbidden)
		}
	}

	backupPath := filepath.Join(dir, "backup", "fleetinator-backup.db")
	counts, err := st.Backup(ctx, backupPath, true)
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if counts.ActiveReservations != 1 || counts.ActiveWorkers != 1 || counts.ActiveAssignments != 1 {
		t.Fatalf("unexpected backup counts: %+v", counts)
	}
	if info, err := os.Stat(backupPath); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("expected backup mode 0600, got %04o err=%v", info.Mode().Perm(), err)
	}

	missingPath := filepath.Join(dir, "missing.db")
	if _, err := OpenExisting(ctx, missingPath); err == nil {
		t.Fatal("expected OpenExisting to fail on missing db")
	}
	if _, err := openDB(ctx, missingPath, false); err == nil {
		t.Fatal("expected openDB(create=false) to fail without creating missing db")
	}
	if _, err := os.Stat(missingPath); !os.IsNotExist(err) {
		t.Fatalf("expected missing db not to be created, stat err=%v", err)
	}
}
