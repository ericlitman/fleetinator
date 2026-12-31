package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

type ReservationState string

const (
	ReservationOffered  ReservationState = "offered"
	ReservationClaimed  ReservationState = "claimed"
	ReservationActive   ReservationState = "active"
	ReservationUnknown  ReservationState = "unknown"
	ReservationReleased ReservationState = "released"
)

type WorkerState string

const (
	WorkerStarting WorkerState = "starting"
	WorkerIdle     WorkerState = "idle"
	WorkerRunning  WorkerState = "running"
	WorkerDraining WorkerState = "draining"
	WorkerExited   WorkerState = "exited"
	WorkerUnknown  WorkerState = "unknown"
)

type AssignmentKind string

const (
	KindRunThese    AssignmentKind = "run-these"
	KindCI          AssignmentKind = "ci"
	KindUnfretMac   AssignmentKind = "unfret-mac"
	KindUnfretLinux AssignmentKind = "unfret-linux"
	KindDelegate    AssignmentKind = "delegate"
)

type ResourceVector struct {
	CPUCores float64 `json:"cpuCores"`
	MemGB    float64 `json:"memGb"`
	SlotKind string  `json:"slotKind,omitempty"`
	SimUser  string  `json:"simUser,omitempty"`
}

type Reservation struct {
	ID        string           `json:"id"`
	Host      string           `json:"host,omitempty"`
	Pool      string           `json:"pool"`
	Resources ResourceVector   `json:"resources"`
	State     ReservationState `json:"state"`
	CreatedAt time.Time        `json:"createdAt"`
	UpdatedAt time.Time        `json:"updatedAt"`
}

type Worker struct {
	ID             string      `json:"id"`
	ReservationID  string      `json:"reservationId"`
	Host           string      `json:"host"`
	SlotKind       string      `json:"slotKind"`
	SlotIndex      int         `json:"slotIndex"`
	SlotName       string      `json:"slotName"`
	RunnerName     string      `json:"runnerName"`
	GitHubRunnerID int64       `json:"githubRunnerId,omitempty"`
	BootID         string      `json:"bootId"`
	UnitName       string      `json:"unitName,omitempty"`
	ContainerID    string      `json:"containerId,omitempty"`
	State          WorkerState `json:"state"`
	StartedAt      time.Time   `json:"startedAt"`
	LastSeenAt     time.Time   `json:"lastSeenAt"`
}

type Assignment struct {
	ID             string          `json:"id"`
	IdempotencyKey string          `json:"idempotencyKey"`
	Kind           AssignmentKind  `json:"kind"`
	Caller         string          `json:"caller"`
	OwnerID        string          `json:"ownerId"`
	Repo           string          `json:"repo,omitempty"`
	Host           string          `json:"host,omitempty"`
	ReservationID  string          `json:"reservationId,omitempty"`
	WorkerID       string          `json:"workerId,omitempty"`
	Priority       int             `json:"priority"`
	Lifecycle      string          `json:"lifecycle"`
	State          string          `json:"state"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
	CreatedAt      time.Time       `json:"createdAt"`
	HeartbeatAt    time.Time       `json:"heartbeatAt"`
	ExpiresAt      *time.Time      `json:"expiresAt,omitempty"`
}

type Counts struct {
	ActiveReservations int `json:"activeReservations"`
	ActiveWorkers      int `json:"activeWorkers"`
	ActiveAssignments  int `json:"activeAssignments"`
}

type Store struct {
	path    string
	db      *sql.DB
	writeMu sync.Mutex
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS reservations (
	id         TEXT PRIMARY KEY,
	host       TEXT NOT NULL DEFAULT '',
	pool       TEXT NOT NULL,
	cpu_cores  REAL NOT NULL DEFAULT 0,
	mem_gb     REAL NOT NULL DEFAULT 0,
	slot_kind  TEXT NOT NULL DEFAULT '',
	sim_user   TEXT NOT NULL DEFAULT '',
	state      TEXT NOT NULL CHECK (state IN ('offered','claimed','active','unknown','released')),
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workers (
	id               TEXT PRIMARY KEY,
	reservation_id   TEXT NOT NULL REFERENCES reservations(id),
	host             TEXT NOT NULL,
	slot_kind        TEXT NOT NULL,
	slot_index       INTEGER NOT NULL CHECK (slot_index > 0),
	slot_name        TEXT NOT NULL,
	runner_name      TEXT NOT NULL DEFAULT '',
	github_runner_id INTEGER NOT NULL DEFAULT 0,
	boot_id          TEXT NOT NULL DEFAULT '',
	unit_name        TEXT NOT NULL DEFAULT '',
	container_id     TEXT NOT NULL DEFAULT '',
	state            TEXT NOT NULL CHECK (state IN ('starting','idle','running','draining','exited','unknown')),
	started_at       TEXT NOT NULL,
	last_seen_at     TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_active_worker_slot
ON workers(host, slot_kind, slot_index)
WHERE state IN ('starting','idle','running','draining','unknown');

CREATE TABLE IF NOT EXISTS assignments (
	id              TEXT PRIMARY KEY,
	idempotency_key TEXT NOT NULL UNIQUE,
	kind            TEXT NOT NULL,
	caller          TEXT NOT NULL,
	owner_id        TEXT NOT NULL,
	repo            TEXT NOT NULL DEFAULT '',
	host            TEXT NOT NULL DEFAULT '',
	reservation_id  TEXT REFERENCES reservations(id),
	worker_id       TEXT REFERENCES workers(id),
	priority        INTEGER NOT NULL,
	lifecycle       TEXT NOT NULL CHECK (lifecycle IN ('t3-run-verified','worker-exit','heartbeat')),
	state           TEXT NOT NULL CHECK (state IN ('queued','pending','active','unknown','completed','failed')),
	metadata        TEXT NOT NULL DEFAULT '{}',
	created_at      TEXT NOT NULL,
	heartbeat_at    TEXT NOT NULL,
	expires_at      TEXT
);

CREATE TABLE IF NOT EXISTS placement_decisions (
	id              INTEGER PRIMARY KEY AUTOINCREMENT,
	created_at      TEXT NOT NULL,
	request_id      TEXT NOT NULL,
	kind            TEXT NOT NULL,
	caller          TEXT NOT NULL,
	repo            TEXT NOT NULL DEFAULT '',
	chosen_host     TEXT NOT NULL DEFAULT '',
	winning_score   REAL NOT NULL DEFAULT 0,
	candidates_json TEXT NOT NULL DEFAULT '[]',
	rejected_json   TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS host_drains (
	host       TEXT PRIMARY KEY,
	drained    INTEGER NOT NULL DEFAULT 0 CHECK (drained IN (0, 1)),
	reason     TEXT NOT NULL DEFAULT '',
	updated_at TEXT NOT NULL
);
`

func Open(ctx context.Context, path string) (*Store, error) {
	return openDB(ctx, path, true)
}

func OpenExisting(ctx context.Context, path string) (*Store, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, fmt.Errorf("resolve source db %s: %w", path, err)
	}
	absPath, err := filepath.Abs(resolved)
	if err != nil {
		return nil, fmt.Errorf("resolve source db %s: %w", path, err)
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return nil, fmt.Errorf("stat source db %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("source db %s must be a regular file", path)
	}
	return openDB(ctx, absPath, false)
}

func sqliteURI(absPath, mode string) string {
	escaped := strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(absPath)
	return "file:" + escaped + "?mode=" + mode
}

func openDB(ctx context.Context, path string, create bool) (*Store, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}
	dir := filepath.Dir(absPath)
	dsn := absPath
	if create {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, fmt.Errorf("create db dir: %w", err)
		}
		f, err := os.OpenFile(absPath, os.O_RDWR|os.O_CREATE, 0600)
		if err != nil {
			return nil, fmt.Errorf("prepare db file: %w", err)
		}
		if err := f.Chmod(0600); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("chmod db file: %w", err)
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
	} else {
		dsn = sqliteURI(absPath, "rw")
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	pragmas := []string{
		"PRAGMA foreign_keys=ON;",
		"PRAGMA synchronous=FULL;",
	}
	if create {
		pragmas = append([]string{"PRAGMA journal_mode=WAL;"}, pragmas...)
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply pragma %q: %w", p, err)
		}
	}
	if create {
		if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("init schema: %w", err)
		}
		for _, sidecar := range []string{absPath, absPath + "-wal", absPath + "-shm"} {
			if err := os.Chmod(sidecar, 0600); err != nil && !errors.Is(err, os.ErrNotExist) {
				_ = db.Close()
				return nil, fmt.Errorf("chmod %s: %w", sidecar, err)
			}
		}
	}
	return &Store{path: absPath, db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) ExecImmediate(ctx context.Context, fn func(conn *sql.Conn) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("begin immediate: %w", err)
	}
	if err := fn(conn); err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

func (s *Store) InsertReservation(ctx context.Context, r Reservation) error {
	return s.ExecImmediate(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
INSERT INTO reservations(id, host, pool, cpu_cores, mem_gb, slot_kind, sim_user, state, created_at, updated_at)
VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			r.ID, r.Host, r.Pool, r.Resources.CPUCores, r.Resources.MemGB, r.Resources.SlotKind, r.Resources.SimUser,
			string(r.State), r.CreatedAt.UTC().Format(time.RFC3339Nano), r.UpdatedAt.UTC().Format(time.RFC3339Nano))
		return err
	})
}

func (s *Store) InsertWorker(ctx context.Context, w Worker) error {
	return s.ExecImmediate(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
INSERT INTO workers(id, reservation_id, host, slot_kind, slot_index, slot_name, runner_name, github_runner_id, boot_id, unit_name, container_id, state, started_at, last_seen_at)
VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			w.ID, w.ReservationID, w.Host, w.SlotKind, w.SlotIndex, w.SlotName, w.RunnerName, w.GitHubRunnerID,
			w.BootID, w.UnitName, w.ContainerID, string(w.State),
			w.StartedAt.UTC().Format(time.RFC3339Nano), w.LastSeenAt.UTC().Format(time.RFC3339Nano))
		return err
	})
}

func (s *Store) InsertAssignment(ctx context.Context, a Assignment) error {
	meta := string(a.Metadata)
	if meta == "" {
		meta = "{}"
	}
	var resID, workerID, expiresAt any
	if a.ReservationID != "" {
		resID = a.ReservationID
	}
	if a.WorkerID != "" {
		workerID = a.WorkerID
	}
	if a.ExpiresAt != nil {
		expiresAt = a.ExpiresAt.UTC().Format(time.RFC3339Nano)
	}
	return s.ExecImmediate(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
INSERT INTO assignments(id, idempotency_key, kind, caller, owner_id, repo, host, reservation_id, worker_id, priority, lifecycle, state, metadata, created_at, heartbeat_at, expires_at)
VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			a.ID, a.IdempotencyKey, string(a.Kind), a.Caller, a.OwnerID, a.Repo, a.Host, resID, workerID,
			a.Priority, a.Lifecycle, a.State, meta,
			a.CreatedAt.UTC().Format(time.RFC3339Nano), a.HeartbeatAt.UTC().Format(time.RFC3339Nano), expiresAt)
		return err
	})
}

func (s *Store) Counts(ctx context.Context) (Counts, error) {
	var c Counts
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM reservations WHERE state != 'released'`).Scan(&c.ActiveReservations); err != nil {
		return c, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM workers WHERE state != 'exited'`).Scan(&c.ActiveWorkers); err != nil {
		return c, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM assignments WHERE state NOT IN ('completed','failed')`).Scan(&c.ActiveAssignments); err != nil {
		return c, err
	}
	return c, nil
}

func resolveCanonicalPath(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved
	}
	if resolvedDir, err := filepath.EvalSymlinks(filepath.Dir(p)); err == nil {
		return filepath.Join(resolvedDir, filepath.Base(p))
	}
	return filepath.Clean(p)
}

func sameTargetPath(srcPath, destPath string) (bool, error) {
	absSrc, err := filepath.Abs(srcPath)
	if err != nil {
		return false, err
	}
	absDest, err := filepath.Abs(destPath)
	if err != nil {
		return false, err
	}
	if filepath.Clean(absSrc) == filepath.Clean(absDest) {
		return true, nil
	}
	if resolveCanonicalPath(absSrc) == resolveCanonicalPath(absDest) {
		return true, nil
	}
	srcInfo, srcErr := os.Stat(absSrc)
	destInfo, destErr := os.Stat(absDest)
	if srcErr == nil && destErr == nil && os.SameFile(srcInfo, destInfo) {
		return true, nil
	}
	return false, nil
}

func (s *Store) Backup(ctx context.Context, destPath string, verify bool) (Counts, error) {
	absDest, err := filepath.Abs(destPath)
	if err != nil {
		return Counts{}, fmt.Errorf("resolve backup path: %w", err)
	}
	for _, protected := range []string{s.path, s.path + "-wal", s.path + "-shm"} {
		same, err := sameTargetPath(protected, absDest)
		if err != nil {
			return Counts{}, err
		}
		if same {
			return Counts{}, errors.New("backup destination must not be the live source database or its WAL/SHM files")
		}
	}
	if info, err := os.Stat(absDest); err == nil {
		if info.IsDir() {
			return Counts{}, fmt.Errorf("backup destination %s is a directory", destPath)
		}
		if _, walErr := os.Stat(absDest + "-wal"); walErr == nil {
			return Counts{}, fmt.Errorf("backup destination %s has an active WAL file; refusing to replace a live SQLite database", destPath)
		}
		if _, shmErr := os.Stat(absDest + "-shm"); shmErr == nil {
			return Counts{}, fmt.Errorf("backup destination %s has an active SHM file; refusing to replace a live SQLite database", destPath)
		}
	}

	destDir := filepath.Dir(absDest)
	if err := os.MkdirAll(destDir, 0700); err != nil {
		return Counts{}, fmt.Errorf("create backup dir: %w", err)
	}
	tmpDir, err := os.MkdirTemp(destDir, ".fleetinator-backup-*")
	if err != nil {
		return Counts{}, fmt.Errorf("create staging backup dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	tmpPath := filepath.Join(tmpDir, "snapshot.db")
	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?", tmpPath); err != nil {
		return Counts{}, fmt.Errorf("vacuum into backup: %w", err)
	}
	if err := os.Chmod(tmpPath, 0600); err != nil {
		return Counts{}, err
	}

	var counts Counts
	if verify {
		counts, err = VerifyBackup(ctx, tmpPath)
		if err != nil {
			return Counts{}, fmt.Errorf("backup verification failed: %w", err)
		}
	}
	if err := os.Rename(tmpPath, absDest); err != nil {
		return Counts{}, err
	}
	df, err := os.Open(destDir)
	if err != nil {
		return Counts{}, fmt.Errorf("open backup dir for sync: %w", err)
	}
	syncErr := df.Sync()
	closeErr := df.Close()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return Counts{}, fmt.Errorf("sync backup dir: %w", err)
	}
	return counts, nil
}

func VerifyBackup(ctx context.Context, backupPath string) (Counts, error) {
	if _, err := os.Stat(backupPath); err != nil {
		return Counts{}, fmt.Errorf("stat backup: %w", err)
	}
	db, err := sql.Open("sqlite", backupPath)
	if err != nil {
		return Counts{}, fmt.Errorf("open backup: %w", err)
	}
	defer func() { _ = db.Close() }()

	var integrity string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&integrity); err != nil {
		return Counts{}, fmt.Errorf("integrity_check: %w", err)
	}
	if strings.ToLower(integrity) != "ok" {
		return Counts{}, fmt.Errorf("integrity_check failed: %s", integrity)
	}

	rows, err := db.QueryContext(ctx, "PRAGMA foreign_key_check;")
	if err != nil {
		return Counts{}, fmt.Errorf("foreign_key_check: %w", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		return Counts{}, errors.New("foreign_key_check reported constraint violation")
	}
	if err := rows.Err(); err != nil {
		return Counts{}, err
	}

	st := &Store{db: db}
	return st.Counts(ctx)
}
