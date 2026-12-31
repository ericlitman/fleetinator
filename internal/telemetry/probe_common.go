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
	Host string
	// SimlockPath overrides the search for the macOS simlock binary.
	SimlockPath string
	prevCPU     cpuSample
	hasPrevCPU  bool
}

type cpuSample struct {
	busy   uint64
	idle   uint64
	iowait uint64
}

func (c *Collector) Collect(ctx context.Context) HostReport {
	home, _ := os.UserHomeDir()
	rep := HostReport{
		Host:      c.Host,
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		SampledAt: time.Now().UTC(),
		CPUCores:  runtime.NumCPU(),
		Disks:     collectDisks(home, "/Volumes/CI"),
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

func collectDisks(paths ...string) []DiskVolume {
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
