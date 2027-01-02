//go:build unix

package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"golang.org/x/sys/unix"
)

var slotKindRe = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

type LeaseMeta struct {
	LeaseID  string `json:"leaseId"`
	WorkerID string `json:"workerId"`
}

// SlotLockedError reports that another process holds the physical worker slot.
type SlotLockedError struct {
	SlotKind string
	Index    int
}

func (e *SlotLockedError) Error() string {
	return fmt.Sprintf("slot %s-%d is locked by another process", e.SlotKind, e.Index)
}

// SlotLocks manages the lock files of supervised worker slots. heavy-run-turn owns its own slot files separately.
type SlotLocks struct {
	dir string
}

func NewSlotLocks(home string) SlotLocks {
	return SlotLocks{dir: filepath.Join(home, ".local", "state", "fleetinator", "slot-locks")}
}

type SlotLock struct {
	file *os.File
}

func (s SlotLocks) path(kind string, index int) string {
	return filepath.Join(s.dir, fmt.Sprintf("%s-%d.lock", kind, index))
}

// Acquire locks a physical slot without waiting. Hold the result from before worker activation until cleanup ends.
func (s SlotLocks) Acquire(slotKind string, index int, meta LeaseMeta) (*SlotLock, error) {
	if !slotKindRe.MatchString(slotKind) {
		return nil, fmt.Errorf("invalid slot kind %q", slotKind)
	}
	if index < 1 {
		return nil, fmt.Errorf("slot index must be >= 1, got %d", index)
	}
	content, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return nil, fmt.Errorf("create slot lock directory: %w", err)
	}
	info, err := os.Stat(s.dir)
	if err != nil {
		return nil, fmt.Errorf("stat slot lock directory: %w", err)
	}
	if info.Mode().Perm() != 0700 {
		return nil, fmt.Errorf("slot lock directory must have mode 0700 (got %04o)", info.Mode().Perm())
	}

	name := s.path(slotKind, index)
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, fmt.Errorf("open slot lock: %w", err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, &SlotLockedError{SlotKind: slotKind, Index: index}
		}
		return nil, fmt.Errorf("lock slot %s-%d: %w", slotKind, index, err)
	}
	_, writeErr := f.WriteAt(content, 0)
	if err := errors.Join(f.Chmod(0600), f.Truncate(int64(len(content))), writeErr); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("write slot lock: %w", err)
	}
	return &SlotLock{file: f}, nil
}

func (l *SlotLock) Release() error {
	return errors.Join(l.file.Truncate(0), l.file.Close())
}
