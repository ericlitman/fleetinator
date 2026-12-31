//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB
}

func Open(ctx context.Context, path string) (*Store, error) {
	return openDB(ctx, path, true)
}

func OpenExisting(ctx context.Context, path string) (*Store, error) {
	return openDB(ctx, path, false)
}

func resolvePath(path string, createParent bool) (string, error) {
	dir, base := filepath.Split(path)
	if base == "" || base == "." || base == ".." {
		return "", fmt.Errorf("path %q must name a file", path)
	}
	if !filepath.IsAbs(path) {
		wd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		dir = wd + string(filepath.Separator) + dir
	}
	if createParent {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return "", err
		}
	}
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolvedDir, base), nil
}

func openOwnedFile(path string, flags int) (*os.File, unix.Stat_t, error) {
	var st unix.Stat_t
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK|flags, 0600)
	if err != nil {
		return nil, st, err
	}
	err = unix.Fstat(int(f.Fd()), &st)
	switch {
	case err != nil:
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		err = fmt.Errorf("%s must be a regular file", path)
	case st.Uid != uint32(os.Geteuid()):
		err = fmt.Errorf("%s must be owned by the current user", path)
	case st.Nlink != 1:
		err = fmt.Errorf("%s must not have additional hard links", path)
	}
	if err != nil {
		_ = f.Close()
		return nil, st, err
	}
	return f, st, nil
}

func makePrivate(path string, flags int) error {
	f, _, err := openOwnedFile(path, flags)
	if err != nil {
		return err
	}
	return errors.Join(f.Chmod(0600), f.Close())
}

func requireNonEmpty(path string) error {
	f, st, err := openOwnedFile(path, 0)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if st.Size == 0 {
		return fmt.Errorf("%s is empty", path)
	}
	return nil
}

func sqliteURI(absPath, mode string) string {
	escaped := strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(absPath)
	return "file:" + escaped + "?mode=" + mode
}

func openDB(ctx context.Context, path string, create bool) (*Store, error) {
	resolved, err := resolvePath(path, create)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}

	mode := "rw"
	pragmas := []string{"PRAGMA foreign_keys=ON;", "PRAGMA synchronous=FULL;"}
	if create {
		mode = "rwc"
		pragmas = []string{"PRAGMA journal_mode=WAL;", "PRAGMA foreign_keys=ON;", "PRAGMA synchronous=FULL;", "PRAGMA user_version=1;"}
		if err := makePrivate(resolved, os.O_CREATE); err != nil {
			return nil, fmt.Errorf("prepare db file: %w", err)
		}
		for _, sidecar := range []string{resolved + "-wal", resolved + "-shm"} {
			if err := makePrivate(sidecar, 0); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("prepare db sidecar: %w", err)
			}
		}
	} else if err := requireNonEmpty(resolved); err != nil {
		return nil, fmt.Errorf("check source db: %w", err)
	}

	db, err := sql.Open("sqlite", sqliteURI(resolved, mode))
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply pragma %q: %w", p, err)
		}
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

var sidecarSuffixes = []string{"-wal", "-shm", "-journal"}

func (s *Store) Backup(ctx context.Context, destPath string) error {
	for _, suffix := range sidecarSuffixes {
		if strings.HasSuffix(strings.ToLower(destPath), suffix) {
			return fmt.Errorf("backup destination %s must not use the SQLite sidecar suffix %s", destPath, suffix)
		}
	}
	dest, err := resolvePath(destPath, false)
	if err != nil {
		return fmt.Errorf("resolve backup path: %w", err)
	}
	destDir, err := os.Open(filepath.Dir(dest))
	if err != nil {
		return fmt.Errorf("open backup dir: %w", err)
	}
	defer func() { _ = destDir.Close() }()

	tmpDir, err := os.MkdirTemp(destDir.Name(), ".fleetinator-backup-*")
	if err != nil {
		return fmt.Errorf("create staging backup dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	tmpPath := filepath.Join(tmpDir, "snapshot.db")
	if err := s.stageBackup(ctx, tmpPath); err != nil {
		return err
	}
	for _, suffix := range sidecarSuffixes {
		_, err := os.Lstat(dest + suffix)
		if err == nil {
			return fmt.Errorf("backup destination %s has an existing SQLite sidecar %s", dest, suffix)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("check backup destination: %w", err)
		}
	}
	if err := os.Link(tmpPath, dest); err != nil {
		return fmt.Errorf("publish backup: %w", err)
	}
	if err := errors.Join(os.Remove(tmpPath), os.Remove(tmpDir)); err != nil {
		return fmt.Errorf("backup published at %s but staging cleanup failed: %w", dest, err)
	}
	if err := errors.Join(destDir.Sync(), destDir.Close()); err != nil {
		return fmt.Errorf("backup published at %s but directory durability could not be confirmed: %w", dest, err)
	}
	return nil
}

func (s *Store) stageBackup(ctx context.Context, path string) error {
	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?", path); err != nil {
		return fmt.Errorf("vacuum into backup: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open staged backup: %w", err)
	}
	if err := errors.Join(f.Chmod(0600), f.Sync(), f.Close()); err != nil {
		return fmt.Errorf("sync staged backup: %w", err)
	}
	if err := VerifyBackup(ctx, path); err != nil {
		return fmt.Errorf("backup verification failed: %w", err)
	}
	return nil
}

func VerifyBackup(ctx context.Context, backupPath string) error {
	info, err := os.Stat(backupPath)
	if err != nil {
		return fmt.Errorf("stat backup: %w", err)
	}
	if info.Size() == 0 {
		return errors.New("backup is empty")
	}
	db, err := sql.Open("sqlite", sqliteURI(backupPath, "ro"))
	if err != nil {
		return fmt.Errorf("open backup: %w", err)
	}
	defer func() { _ = db.Close() }()

	var integrity string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check;").Scan(&integrity); err != nil {
		return fmt.Errorf("integrity_check: %w", err)
	}
	if integrity != "ok" {
		return fmt.Errorf("integrity_check failed: %s", integrity)
	}

	rows, err := db.QueryContext(ctx, "PRAGMA foreign_key_check;")
	if err != nil {
		return fmt.Errorf("foreign_key_check: %w", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		return errors.New("foreign_key_check reported constraint violation")
	}
	return rows.Err()
}
