//go:build unix

package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"syscall"
	"testing"

	"github.com/ericlitman/fleetinator/internal/scorer"
)

func privateTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	return dir
}

func openStore(t *testing.T, path string) *Store {
	t.Helper()
	st, err := Open(context.Background(), path)
	if err != nil {
		t.Fatalf("Open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func readNotes(t *testing.T, st *Store) []string {
	t.Helper()
	rows, err := st.db.Query(`SELECT body FROM notes ORDER BY id`)
	if err != nil {
		t.Fatalf("query notes: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var got []string
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatalf("scan note: %v", err)
		}
		got = append(got, body)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read notes: %v", err)
	}
	return got
}

func dumpTable(t *testing.T, st *Store, table string) []string {
	t.Helper()
	rows, err := st.db.Query(`SELECT * FROM ` + table + ` ORDER BY 1`)
	if err != nil {
		t.Fatalf("query %s: %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns of %s: %v", table, err)
	}
	var out []string
	for rows.Next() {
		values := make([]any, len(columns))
		targets := make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		if err := rows.Scan(targets...); err != nil {
			t.Fatalf("scan %s: %v", table, err)
		}
		out = append(out, fmt.Sprintf("%v", values))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read %s: %v", table, err)
	}
	return out
}

func requireMode(t *testing.T, path string, want os.FileMode) os.FileInfo {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat: %v", err)
	}
	if info.Mode().Perm() != want {
		t.Fatalf("%s: expected mode %04o, got %04o", path, want, info.Mode().Perm())
	}
	return info
}

func TestBackupRestoresExactRows(t *testing.T) {
	ctx := context.Background()
	dir := privateTempDir(t)
	dbPath := filepath.Join(dir, "state?a#b%41", "fleetinator.db")
	st := openStore(t, dbPath)

	requireMode(t, filepath.Dir(dbPath), 0700)
	if info := requireMode(t, dbPath, 0600); info.Size() == 0 {
		t.Fatal("expected a newly opened database to be non-empty")
	}
	var syncMode int
	if err := st.db.QueryRow(`PRAGMA synchronous`).Scan(&syncMode); err != nil || syncMode != 2 {
		t.Fatalf("expected synchronous=FULL (2), got %d err=%v", syncMode, err)
	}

	placed := []Reservation{
		reserve(t, st, ciRequest("worker")),
		reserve(t, st, ReservationRequest{IdempotencyKey: "heartbeat", WorktreePath: "/w/tree"}),
		reserve(t, st, ReservationRequest{IdempotencyKey: "cloud", ResourceVector: scorer.ResourceVector{CPUCores: 99, Overflow: "cloud"}}),
	}
	if err := st.Drain(ctx, "linux-2", "maintenance", testNow); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	want := []string{"checkpointed", "wal only"}
	for _, stmt := range []string{
		`CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)`,
		`INSERT INTO notes(body) VALUES ('checkpointed')`,
		`PRAGMA wal_checkpoint(TRUNCATE)`,
		`INSERT INTO notes(body) VALUES ('wal only')`,
	} {
		if _, err := st.db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	if info := requireMode(t, dbPath+"-wal", 0600); info.Size() == 0 {
		t.Fatal("expected the last insert to remain in the WAL")
	}
	requireMode(t, dbPath+"-shm", 0600)

	backupDir := filepath.Join(dir, "backups?a#b%41")
	if err := os.Mkdir(backupDir, 0700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	backupPath := filepath.Join(backupDir, "fleet?1.db")
	if err := st.Backup(ctx, backupPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	info := requireMode(t, backupPath, 0600)
	if nlink := info.Sys().(*syscall.Stat_t).Nlink; nlink != 1 {
		t.Fatalf("expected one link to the backup, got %d", nlink)
	}
	entries, err := os.ReadDir(backupDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected only the published backup, got %v err=%v", entries, err)
	}

	raw, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("read backup: %v", err)
	}
	restoredPath := filepath.Join(dir, "restored.db")
	if err := os.WriteFile(restoredPath, raw, 0600); err != nil {
		t.Fatalf("write restored db: %v", err)
	}
	restored, err := OpenExisting(ctx, restoredPath)
	if err != nil {
		t.Fatalf("OpenExisting: %v", err)
	}
	defer func() { _ = restored.Close() }()
	if got := readNotes(t, restored); !slices.Equal(got, want) {
		t.Fatalf("expected restored rows %q, got %q", want, got)
	}

	for _, res := range placed {
		if got, err := restored.Reservation(ctx, res.ID); err != nil || !reflect.DeepEqual(got, res) {
			t.Fatalf("expected restored reservation %+v, got %+v err=%v", res, got, err)
		}
	}
	for _, table := range []string{"reservations", "workers", "assignments", "host_drains", "placement_decisions"} {
		before, after := dumpTable(t, st, table), dumpTable(t, restored, table)
		if len(before) == 0 || !slices.Equal(before, after) {
			t.Fatalf("%s: expected restored rows %q, got %q", table, before, after)
		}
	}
	if _, err := restored.db.Exec(`DELETE FROM reservations`); err == nil {
		t.Fatal("expected foreign keys to be enforced on the restored database")
	}

	violatingPath := filepath.Join(dir, "violating.db")
	for _, stmt := range []string{
		`PRAGMA foreign_keys=OFF`,
		`CREATE TABLE tags (note_id INTEGER REFERENCES notes(id))`,
		`INSERT INTO tags(note_id) VALUES (99)`,
		`VACUUM INTO '` + violatingPath + `'`,
	} {
		if _, err := st.db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	violating, err := os.ReadFile(violatingPath)
	if err != nil {
		t.Fatalf("read violating backup: %v", err)
	}
	corrupted := slices.Clone(raw)
	corrupted[len(raw)/2] = 0xff
	verifyDir := t.TempDir()
	cases := map[string]struct {
		raw []byte
		ok  bool
	}{
		"snapshot":              {raw, true},
		"empty":                 {nil, false},
		"truncated":             {raw[:len(raw)/2], false},
		"corrupted":             {corrupted, false},
		"foreign key violation": {violating, false},
	}
	for name, tc := range cases {
		path := filepath.Join(verifyDir, name)
		if err := os.WriteFile(path, tc.raw, 0600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		if err := verifyBackup(ctx, path); (err == nil) != tc.ok {
			t.Errorf("verifyBackup %s: expected ok=%v, got %v", name, tc.ok, err)
		}
	}
	if entries, err := os.ReadDir(verifyDir); err != nil || len(entries) != len(cases) {
		t.Errorf("expected verification to create no sidecars, got %v err=%v", entries, err)
	}
}

func TestBackupRejectsUnsafeDestinations(t *testing.T) {
	ctx := context.Background()
	dir := privateTempDir(t)
	dbPath := filepath.Join(dir, "fleetinator.db")
	st := openStore(t, dbPath)
	if _, err := st.db.Exec(`CREATE TABLE notes (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	for _, name := range []string{"existing.db", "wal.db-wal", "shm.db-shm", "journal.db-journal"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("keep"), 0600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := os.Symlink(filepath.Join(dir, "absent.db"), filepath.Join(dir, "link.db")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	for name, mode := range map[string]os.FileMode{"readable": 0755, "writable": 0777} {
		if err := os.Mkdir(filepath.Join(dir, name), 0700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.Chmod(filepath.Join(dir, name), mode); err != nil {
			t.Fatalf("chmod: %v", err)
		}
	}
	before, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}

	for _, dest := range []string{
		dbPath,
		filepath.Join(dir, "existing.db"),
		filepath.Join(dir, "link.db"),
		filepath.Join(dir, "wal.db"),
		filepath.Join(dir, "shm.db"),
		filepath.Join(dir, "journal.db"),
		filepath.Join(dir, "new.db-wal"),
		filepath.Join(dir, "new.db-WAL"),
		filepath.Join(dir, "new.db-shm"),
		filepath.Join(dir, "new.db-journal"),
		filepath.Join(dir, "missing", "new.db"),
		filepath.Join(dir, "readable", "new.db"),
		filepath.Join(dir, "writable", "new.db"),
		"",
		dir + "/",
		dir + "/.",
		dir + "/..",
	} {
		if err := st.Backup(ctx, dest); err == nil {
			t.Errorf("expected Backup to reject %q", dest)
		}
	}

	after, err := os.ReadDir(dir)
	if err != nil || len(after) != len(before) {
		t.Fatalf("expected rejected backups to leave no files, before=%v after=%v err=%v", before, after, err)
	}
	if raw, err := os.ReadFile(filepath.Join(dir, "existing.db")); err != nil || string(raw) != "keep" {
		t.Fatalf("expected the existing destination to be unchanged, got %q err=%v", raw, err)
	}
}

func TestPathsResolveSymlinkParentLikeTheKernel(t *testing.T) {
	ctx := context.Background()
	dir := privateTempDir(t)
	if err := os.MkdirAll(filepath.Join(dir, "real", "nested"), 0700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.Symlink(filepath.Join(dir, "real", "nested"), filepath.Join(dir, "link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	t.Chdir(dir)

	st := openStore(t, "link/../fleet.db")
	requireMode(t, filepath.Join(dir, "real", "fleet.db"), 0600)
	if err := st.Backup(ctx, dir+"/link/../backup.db"); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	requireMode(t, filepath.Join(dir, "real", "backup.db"), 0600)
	for _, name := range []string{"fleet.db", "backup.db"} {
		if _, err := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("expected no %s at the lexically cleaned path, err=%v", name, err)
		}
	}
	existing, err := OpenExisting(ctx, "link/../backup.db")
	if err != nil {
		t.Fatalf("OpenExisting: %v", err)
	}
	_ = existing.Close()
}

func TestOpenRejectsUnsafeFiles(t *testing.T) {
	ctx := context.Background()
	dir := privateTempDir(t)
	path := func(name string) string { return filepath.Join(dir, name) }

	for _, name := range []string{"readable", "writable"} {
		if err := os.Mkdir(path(name), 0700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
	}
	for _, name := range []string{
		"valid.db", "linked.db", "versioned.db",
		"wal.db", "shm.db", "journal.db", "linked-wal.db", "linked-shm.db", "linked-journal.db",
		"readable/fleet.db", "writable/fleet.db",
	} {
		st, err := Open(ctx, path(name))
		if err != nil {
			t.Fatalf("Open %s: %v", name, err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Close %s: %v", name, err)
		}
	}
	if err := os.WriteFile(path("empty.db"), nil, 0600); err != nil {
		t.Fatalf("write empty: %v", err)
	}
	if err := os.Link(path("linked.db"), path("linked-alias.db")); err != nil {
		t.Fatalf("link: %v", err)
	}
	if err := os.Symlink(path("valid.db"), path("symlink.db")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	for _, suffix := range sidecarSuffixes {
		name := suffix[1:]
		if err := os.Symlink(path("valid.db"), path(name+".db"+suffix)); err != nil {
			t.Fatalf("symlink sidecar: %v", err)
		}
		if err := os.WriteFile(path("linked-"+name+".target"), []byte("keep"), 0600); err != nil {
			t.Fatalf("write sidecar target: %v", err)
		}
		if err := os.Link(path("linked-"+name+".target"), path("linked-"+name+".db"+suffix)); err != nil {
			t.Fatalf("link sidecar: %v", err)
		}
		for _, db := range []string{"new" + name + ".db", "empty.db"} {
			if err := os.WriteFile(path(db+suffix), []byte("keep"), 0600); err != nil {
				t.Fatalf("write unrelated sidecar: %v", err)
			}
		}
	}
	for name, mode := range map[string]os.FileMode{"readable": 0755, "writable": 0777} {
		if err := os.Chmod(path(name), mode); err != nil {
			t.Fatalf("chmod: %v", err)
		}
	}
	if err := os.Mkdir(path("dir.db"), 0700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	unsafe := []string{
		"empty.db", "linked.db", "symlink.db", "dir.db",
		"wal.db", "shm.db", "journal.db", "linked-wal.db", "linked-shm.db", "linked-journal.db",
		"readable/fleet.db", "writable/fleet.db",
	}
	for _, name := range append([]string{"missing.db"}, unsafe...) {
		if st, err := OpenExisting(ctx, path(name)); err == nil {
			_ = st.Close()
			t.Errorf("expected OpenExisting to reject %s", name)
		}
	}
	if _, err := os.Lstat(path("missing.db")); !os.IsNotExist(err) {
		t.Errorf("expected OpenExisting not to create missing.db, err=%v", err)
	}
	for _, name := range append([]string{
		"newwal.db", "newshm.db", "newjournal.db",
		"new.db-wal", "new.db-WAL", "new.db-shm", "new.db-journal",
	}, unsafe...) {
		if st, err := Open(ctx, path(name)); err == nil {
			_ = st.Close()
			t.Errorf("expected Open to reject %s", name)
		}
	}
	for _, suffix := range sidecarSuffixes {
		db := path("new" + suffix[1:] + ".db")
		for _, sidecar := range []string{db + suffix, path("empty.db" + suffix)} {
			if raw, err := os.ReadFile(sidecar); err != nil || string(raw) != "keep" {
				t.Errorf("expected the unrelated %s to be unchanged, got %q err=%v", sidecar, raw, err)
			}
		}
		if _, err := os.Lstat(db); !os.IsNotExist(err) {
			t.Errorf("expected Open not to leave %s, err=%v", db, err)
		}
	}

	versioned, err := OpenExisting(ctx, path("versioned.db"))
	if err != nil {
		t.Fatalf("OpenExisting versioned.db: %v", err)
	}
	if _, err := versioned.db.Exec(`PRAGMA user_version=57`); err != nil {
		t.Fatalf("set user_version: %v", err)
	}
	if err := versioned.Close(); err != nil {
		t.Fatalf("Close versioned.db: %v", err)
	}
	var version int
	if err := openStore(t, path("versioned.db")).db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != 57 {
		t.Errorf("expected Open to keep user_version 57, got %d err=%v", version, err)
	}
}
