//go:build unix

package telemetry

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

type slotFilePayload struct {
	PID          int    `json:"pid"`
	Label        string `json:"label"`
	LeaseID      string `json:"leaseId"`
	WorktreePath string `json:"cwd"`
}

func ProbeHeavySlots(dir string) ([]HeavySlotHolder, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var holders []HeavySlotHolder
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		slotNum, ok := parseNumericSlotName(entry.Name())
		if !ok {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		held, raw, err := probeFlock(path)
		if err != nil || !held {
			continue
		}
		holders = append(holders, parseSlotHolder(slotNum, raw))
	}
	slices.SortFunc(holders, func(a, b HeavySlotHolder) int {
		return a.Slot - b.Slot
	})
	return holders, nil
}

func parseNumericSlotName(name string) (int, bool) {
	n, err := strconv.Atoi(name)
	if err != nil || n <= 0 || strconv.Itoa(n) != name {
		return 0, false
	}
	return n, true
}

func probeFlock(path string) (bool, string, error) {
	f, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return false, "", err
	}
	defer func() { _ = f.Close() }()

	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			data, _ := os.ReadFile(path)
			return true, strings.TrimSpace(string(data)), nil
		}
		return false, "", err
	}
	_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
	return false, "", nil
}

func parseSlotHolder(slot int, raw string) HeavySlotHolder {
	holder := HeavySlotHolder{Slot: slot, Raw: raw}
	if raw == "" {
		return holder
	}
	var payload slotFilePayload
	if strings.HasPrefix(raw, "{") && json.Unmarshal([]byte(raw), &payload) == nil {
		holder.PID = payload.PID
		holder.Label = payload.Label
		holder.LeaseID = payload.LeaseID
		holder.WorktreePath = payload.WorktreePath
		return holder
	}
	holder.Label = raw
	return holder
}
