//go:build darwin

package telemetry

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

var darwinPageSizeRe = regexp.MustCompile(`page size of (\d+) bytes`)

func (c *Collector) collectOS(ctx context.Context, rep *HostReport) {
	var (
		wg         sync.WaitGroup
		totalBytes uint64
		availBytes uint64
		hasAvail   bool
	)
	wg.Go(func() { rep.BootID = sysctlString(ctx, "kern.bootsessionuuid") })
	wg.Go(func() {
		fields := strings.Fields(strings.Trim(sysctlString(ctx, "vm.loadavg"), "{} "))
		if len(fields) >= 3 {
			rep.Load1, _ = strconv.ParseFloat(fields[0], 64)
			rep.Load5, _ = strconv.ParseFloat(fields[1], 64)
			rep.Load15, _ = strconv.ParseFloat(fields[2], 64)
		}
	})
	wg.Go(func() { totalBytes, _ = strconv.ParseUint(sysctlString(ctx, "hw.memsize"), 10, 64) })
	wg.Go(func() { availBytes, hasAvail = readDarwinAvailMem(ctx) })
	wg.Go(func() {
		rep.Pressure = parseDarwinPressure(sysctlString(ctx, "kern.memorystatus_vm_pressure_level"))
	})
	wg.Go(func() {
		if used, ok := readDarwinCPUUsed(ctx); ok {
			rep.CPUUsedPercent = &used
		}
	})
	wg.Go(func() { rep.Simlock, rep.SimlockError = c.readSimlock(ctx) })
	wg.Wait()

	if totalBytes > 0 {
		totalGB := float64(totalBytes) / (1024 * 1024 * 1024)
		rep.MemTotalGB = &totalGB
		if hasAvail {
			availGB := float64(availBytes) / (1024 * 1024 * 1024)
			ratio := availGB / totalGB
			rep.MemAvailGB = &availGB
			rep.MemAvailRatio = &ratio
		}
	}
}

func (c *Collector) resolveSimlock() (string, bool) {
	if c.SimlockPath != "" {
		return c.SimlockPath, true
	}
	if home, err := os.UserHomeDir(); err == nil {
		installed := filepath.Join(home, ".local", "bin", "simlock")
		if _, err := os.Stat(installed); err == nil {
			return installed, true
		}
	}
	found, err := exec.LookPath("simlock")
	return found, err == nil
}

func (c *Collector) readSimlock(ctx context.Context) (*SimlockStatus, string) {
	binary, ok := c.resolveSimlock()
	if !ok {
		return nil, ""
	}
	out, err := exec.CommandContext(ctx, binary, "status", "--json").Output()
	if err != nil {
		return nil, fmt.Sprintf("simlock status: %v", err)
	}
	status, err := parseSimlockStatus(out)
	if err != nil {
		return nil, err.Error()
	}
	return status, ""
}

func sysctlString(ctx context.Context, key string) string {
	out, err := exec.CommandContext(ctx, "sysctl", "-n", key).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func readDarwinAvailMem(ctx context.Context) (uint64, bool) {
	out, err := exec.CommandContext(ctx, "vm_stat").Output()
	if err != nil {
		return 0, false
	}
	text := string(out)
	m := darwinPageSizeRe.FindStringSubmatch(text)
	if m == nil {
		return 0, false
	}
	pageSize, err := strconv.ParseUint(m[1], 10, 64)
	if err != nil {
		return 0, false
	}
	var freePages, inactivePages, speculativePages uint64
	for _, line := range strings.Split(text, "\n") {
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(v), "."), 10, 64)
		if err != nil {
			continue
		}
		switch strings.TrimSpace(k) {
		case "Pages free":
			freePages = n
		case "Pages inactive":
			inactivePages = n
		case "Pages speculative":
			speculativePages = n
		}
	}
	avail := (freePages + inactivePages + speculativePages) * pageSize
	return avail, avail > 0
}

func readDarwinCPUUsed(ctx context.Context) (float64, bool) {
	out, err := exec.CommandContext(ctx, "iostat", "-C", "-n", "0", "-c", "2", "-w", "1").Output()
	if err != nil {
		return 0, false
	}
	return parseDarwinIostatCPU(string(out))
}
