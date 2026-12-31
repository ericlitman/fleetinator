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
	db   *sql.DB
	path string
}

func Open(ctx context.Context, path string) (*Store, error) {
	return openDB(ctx, path, true)
}

func OpenExisting(ctx context.Context, path string) (*Store, error) {
	return openDB(ctx, path, false)
}

const stagedName = "snapshot.db"

var sidecarSuffixes = []string{"-wal", "-shm", "-journal"}

const openDirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC

func requirePrivateDir(fd int, name string) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("stat directory %s: %w", name, err)
	}
	switch {
	case st.Mode&unix.S_IFMT != unix.S_IFDIR:
		return fmt.Errorf("%s must be a directory", name)
	case st.Uid != uint32(os.Geteuid()):
		return fmt.Errorf("directory %s must be owned by the current user", name)
	case st.Mode&0o077 != 0:
		return fmt.Errorf("directory %s must have mode 0700 (got %04o)", name, st.Mode&0o777)
	}
	return nil
}

func requireTrustedAncestor(fd int, name string) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("stat directory %s: %w", name, err)
	}
	switch {
	case st.Mode&unix.S_IFMT != unix.S_IFDIR:
		return fmt.Errorf("%s must be a directory", name)
	case st.Uid != 0 && st.Uid != uint32(os.Geteuid()):
		return fmt.Errorf("parent directory %s must be owned by root or the current user", name)
	case st.Mode&0o022 != 0 && st.Mode&unix.S_ISVTX == 0:
		return fmt.Errorf("parent directory %s must not be group- or world-writable without the sticky bit (got %04o)", name, st.Mode&0o7777)
	}
	return nil
}

func openPrivateDirAt(parentFD int, name string) (int, error) {
	fd, err := unix.Openat(parentFD, name, openDirFlags, 0)
	if err != nil {
		return -1, fmt.Errorf("open directory %s: %w", name, err)
	}
	if err := requirePrivateDir(fd, name); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

func openPrivateDir(resolvedDir string) (int, error) {
	if !filepath.IsAbs(resolvedDir) {
		return -1, fmt.Errorf("directory %s must be an absolute path", resolvedDir)
	}
	curPath := "/"
	curFD, err := unix.Open(curPath, openDirFlags, 0)
	if err != nil {
		return -1, fmt.Errorf("open directory %s: %w", curPath, err)
	}
	for _, part := range strings.Split(strings.TrimPrefix(resolvedDir, "/"), "/") {
		if part == "" {
			continue
		}
		if err := requireTrustedAncestor(curFD, curPath); err != nil {
			_ = unix.Close(curFD)
			return -1, err
		}
		curPath = filepath.Join(curPath, part)
		nextFD, err := unix.Openat(curFD, part, openDirFlags, 0)
		_ = unix.Close(curFD)
		if err != nil {
			return -1, fmt.Errorf("open directory %s: %w", curPath, err)
		}
		curFD = nextFD
	}
	if err := requirePrivateDir(curFD, resolvedDir); err != nil {
		_ = unix.Close(curFD)
		return -1, err
	}
	return curFD, nil
}

func resolvePrivatePath(path string, createParent bool) (resolved string, dirFD int, base string, err error) {
	dir, base := filepath.Split(path)
	if base == "" || base == "." || base == ".." {
		return "", -1, "", fmt.Errorf("path %q must name a file", path)
	}
	for _, suffix := range sidecarSuffixes {
		if strings.HasSuffix(strings.ToLower(base), suffix) {
			return "", -1, "", fmt.Errorf("%s must not use the SQLite sidecar suffix %s", path, suffix)
		}
	}
	if !filepath.IsAbs(path) {
		wd, err := os.Getwd()
		if err != nil {
			return "", -1, "", err
		}
		dir = wd + string(filepath.Separator) + dir
	}
	if createParent {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return "", -1, "", err
		}
	}
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", -1, "", err
	}
	dirFD, err = openPrivateDir(resolvedDir)
	if err != nil {
		return "", -1, "", err
	}
	return filepath.Join(resolvedDir, base), dirFD, base, nil
}

func openOwnedAt(dirFD int, name string) (*os.File, unix.Stat_t, error) {
	var st unix.Stat_t
	fd, err := unix.Openat(dirFD, name, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, st, fmt.Errorf("open %s: %w", name, err)
	}
	err = unix.Fstat(fd, &st)
	switch {
	case err != nil:
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		err = fmt.Errorf("%s must be a regular file", name)
	case st.Uid != uint32(os.Geteuid()):
		err = fmt.Errorf("%s must be owned by the current user", name)
	case st.Nlink != 1:
		err = fmt.Errorf("%s must not have additional hard links", name)
	}
	if err != nil {
		_ = unix.Close(fd)
		return nil, st, err
	}
	return os.NewFile(uintptr(fd), name), st, nil
}

func requireNoSidecars(dirFD int, base string) error {
	for _, suffix := range sidecarSuffixes {
		var st unix.Stat_t
		err := unix.Fstatat(dirFD, base+suffix, &st, unix.AT_SYMLINK_NOFOLLOW)
		if err == nil {
			return fmt.Errorf("%s has an existing SQLite sidecar %s", base, suffix)
		}
		if !errors.Is(err, unix.ENOENT) {
			return fmt.Errorf("check %s: %w", base+suffix, err)
		}
	}
	return nil
}

func createPrivateAt(dirFD int, base string) error {
	fd, err := unix.Openat(dirFD, base, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0600)
	if err != nil {
		return fmt.Errorf("create %s: %w", base, err)
	}
	f := os.NewFile(uintptr(fd), base)
	if err := requireNoSidecars(dirFD, base); err != nil {
		return errors.Join(err, f.Close(), unix.Unlinkat(dirFD, base, 0))
	}
	return errors.Join(f.Chmod(0600), f.Close())
}

func checkExistingAt(dirFD int, base string, makePrivate bool) error {
	for _, suffix := range append([]string{""}, sidecarSuffixes...) {
		f, st, err := openOwnedAt(dirFD, base+suffix)
		if suffix != "" && errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return err
		}
		if makePrivate {
			err = f.Chmod(0600)
		} else if suffix == "" && st.Size == 0 {
			err = fmt.Errorf("%s is empty", base)
		}
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	return nil
}

func sqliteURI(absPath, mode string) string {
	escaped := strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23").Replace(absPath)
	return "file:" + escaped + "?mode=" + mode
}

func openDB(ctx context.Context, path string, create bool) (*Store, error) {
	resolved, dirFD, base, err := resolvePrivatePath(path, create)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}
	defer func() { _ = unix.Close(dirFD) }()

	mode := "rw"
	pragmas := []string{"PRAGMA foreign_keys=ON;", "PRAGMA synchronous=FULL;"}
	if create {
		mode = "rwc"
		pragmas = []string{"PRAGMA journal_mode=WAL;", "PRAGMA foreign_keys=ON;", "PRAGMA synchronous=FULL;"}
		err = createPrivateAt(dirFD, base)
	}
	if !create || errors.Is(err, unix.EEXIST) {
		err = checkExistingAt(dirFD, base, create)
	}
	if err != nil {
		return nil, fmt.Errorf("prepare db files: %w", err)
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
	return &Store{db: db, path: resolved}, nil
}

func (s *Store) Path() string {
	return s.path
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) Backup(ctx context.Context, destPath string) error {
	dest, destDirFD, base, err := resolvePrivatePath(destPath, false)
	if err != nil {
		return fmt.Errorf("resolve backup path: %w", err)
	}
	destDir := os.NewFile(uintptr(destDirFD), filepath.Dir(dest))
	defer func() { _ = destDir.Close() }()

	tmpDir, err := os.MkdirTemp(destDir.Name(), ".fleetinator-backup-*")
	if err != nil {
		return fmt.Errorf("create staging backup dir: %w", err)
	}
	tmpDirBase := filepath.Base(tmpDir)
	defer func() { _ = unix.Unlinkat(destDirFD, tmpDirBase, unix.AT_REMOVEDIR) }()
	tmpDirFD, err := openPrivateDirAt(destDirFD, tmpDirBase)
	if err != nil {
		return fmt.Errorf("open staging backup dir: %w", err)
	}
	defer func() {
		_ = unix.Unlinkat(tmpDirFD, stagedName, 0)
		_ = unix.Close(tmpDirFD)
	}()

	if err := s.stageBackup(ctx, tmpDirFD, filepath.Join(tmpDir, stagedName)); err != nil {
		return err
	}
	if err := requireNoSidecars(destDirFD, base); err != nil {
		return fmt.Errorf("check backup destination: %w", err)
	}
	if err := unix.Linkat(tmpDirFD, stagedName, destDirFD, base, 0); err != nil {
		return fmt.Errorf("publish backup %s: %w", dest, err)
	}
	if err := errors.Join(
		unix.Unlinkat(tmpDirFD, stagedName, 0),
		unix.Unlinkat(destDirFD, tmpDirBase, unix.AT_REMOVEDIR),
	); err != nil {
		return fmt.Errorf("backup published at %s but staging cleanup failed: %w", dest, err)
	}
	if err := destDir.Sync(); err != nil {
		return fmt.Errorf("backup published at %s but directory durability could not be confirmed: %w", dest, err)
	}
	return nil
}

func (s *Store) stageBackup(ctx context.Context, tmpDirFD int, path string) error {
	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?", path); err != nil {
		return fmt.Errorf("vacuum into backup: %w", err)
	}
	f, staged, err := openOwnedAt(tmpDirFD, stagedName)
	if err != nil {
		return fmt.Errorf("open staged backup: %w", err)
	}
	if err := errors.Join(f.Chmod(0600), f.Sync(), f.Close()); err != nil {
		return fmt.Errorf("sync staged backup: %w", err)
	}
	if err := VerifyBackup(ctx, path); err != nil {
		return fmt.Errorf("backup verification failed: %w", err)
	}
	var verified unix.Stat_t
	if err := unix.Fstatat(tmpDirFD, stagedName, &verified, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("stat verified backup: %w", err)
	}
	if verified.Dev != staged.Dev || verified.Ino != staged.Ino {
		return errors.New("staged backup was replaced during verification")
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
