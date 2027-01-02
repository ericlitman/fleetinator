//go:build unix

package telemetry

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func ProbeHeavySlots(dir string) ([]SlotHolder, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var holders []SlotHolder
	for _, entry := range entries {
		slot, ok := parseNumericSlotName(entry.Name())
		if !ok || entry.IsDir() {
			continue
		}
		content, held, err := readIfLocked(filepath.Join(dir, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if held {
			holders = append(holders, parseSlotHolder(slot, content))
		}
	}
	slices.SortFunc(holders, func(a, b SlotHolder) int { return cmp.Compare(a.Slot, b.Slot) })
	return holders, nil
}

func parseNumericSlotName(name string) (int, bool) {
	n, err := strconv.Atoi(name)
	if err != nil || n <= 0 || strconv.Itoa(n) != name {
		return 0, false
	}
	return n, true
}

func parseSlotHolder(slot int, content []byte) SlotHolder {
	content = bytes.TrimSpace(content)
	if !bytes.HasPrefix(content, []byte("{")) {
		text := string(content)
		if i := strings.LastIndex(text, " since "); i >= 0 {
			text = text[:i]
		}
		return SlotHolder{Slot: slot, Label: text, Legacy: true}
	}
	var meta struct {
		ThreadID              string `json:"threadId,omitempty"`
		WorkflowEnvironmentID string `json:"workflowEnvironmentId,omitempty"`
		WorkflowRunID         string `json:"workflowRunId,omitempty"`
		PID                   int    `json:"pid"`
		Label                 string `json:"label"`
		LeaseID               string `json:"leaseId"`
		CWD                   string `json:"cwd"`
	}
	dec := json.NewDecoder(bytes.NewReader(content))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&meta); err != nil || meta.PID <= 0 {
		return SlotHolder{Slot: slot, Malformed: true}
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return SlotHolder{Slot: slot, Malformed: true}
	}
	return SlotHolder{Slot: slot, PID: meta.PID, Label: meta.Label, LeaseID: meta.LeaseID, CWD: meta.CWD,
		ThreadID: meta.ThreadID, WorkflowEnvironmentID: meta.WorkflowEnvironmentID, WorkflowRunID: meta.WorkflowRunID}
}

func readIfLocked(path string) (content []byte, held bool, err error) {
	f, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = f.Close() }()

	err = unix.Flock(int(f.Fd()), unix.LOCK_SH|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		content, err = io.ReadAll(f)
		return content, true, err
	}
	if err != nil {
		return nil, false, &os.PathError{Op: "flock", Path: path, Err: err}
	}
	return nil, false, unix.Flock(int(f.Fd()), unix.LOCK_UN)
}
