//go:build unix

package telemetry

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"golang.org/x/sys/unix"
)

type Collector struct {
	SuperviseCI bool
	Host        string
	// SimlockPath overrides the search for the macOS simlock binary.
	SimlockPath string
	prevCPU     cpuSample
	hasPrevCPU  bool
}

const ciVolume = "/Volumes/CI"

type cpuSample struct {
	busy   uint64
	idle   uint64
	iowait uint64
}

func (c *Collector) Collect(ctx context.Context) HostReport {
	home, _ := os.UserHomeDir()
	volumes := []string{home}
	if isMountpoint(ciVolume) {
		volumes = append(volumes, ciVolume)
	}
	rep := HostReport{
		Host:      c.Host,
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		SampledAt: time.Now().UTC(),
		CPUCores:  runtime.NumCPU(),
		Disks:     collectDisks(volumes),
	}
	c.collectOS(ctx, &rep)
	holders, err := ProbeHeavySlots(filepath.Join(home, ".cache", "heavy-run-turn"))
	if err != nil {
		rep.HeavySlotError = err.Error()
	}
	rep.HeavySlotHolders = holders
	for _, holder := range holders {
		rep.HeavySlots = append(rep.HeavySlots, holder.Slot)
	}
	return rep
}

func (r *HostReport) AttachT3(sample *T3Report) {
	r.T3 = sample
	if sample == nil {
		return
	}
	for i, h := range r.HeavySlotHolders {
		if h.ThreadID != "" && h.LeaseID == "" {
			if thread := sample.threads[h.ThreadID]; thread.WorkflowRunID != "" {
				r.HeavySlotHolders[i].WorkflowEnvironmentID = thread.WorkflowEnvironmentID
				r.HeavySlotHolders[i].WorkflowRunID = thread.WorkflowRunID
			}
		}
	}
}

func isMountpoint(path string) bool {
	var st, parent unix.Stat_t
	return unix.Stat(path, &st) == nil && unix.Stat(filepath.Dir(path), &parent) == nil && st.Dev != parent.Dev
}

func collectDisks(paths []string) []DiskVolume {
	var vols []DiskVolume
	for _, p := range paths {
		var st unix.Statfs_t
		if err := unix.Statfs(p, &st); err != nil {
			continue
		}
		bsize := float64(st.Bsize)
		vols = append(vols, DiskVolume{
			Path:    p,
			FreeGB:  (float64(st.Bavail) * bsize) / (1024 * 1024 * 1024),
			TotalGB: (float64(st.Blocks) * bsize) / (1024 * 1024 * 1024),
		})
	}
	return vols
}
