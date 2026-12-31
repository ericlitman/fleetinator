//go:build darwin

package telemetry

import (
	"context"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	darwinPageSizeRe = regexp.MustCompile(`page size of (\d+) bytes`)
	darwinCPUIdleRe  = regexp.MustCompile(`([0-9.]+)%\s+idle`)
)

func (c *Collector) collectOS(ctx context.Context, rep *HostReport) {
	rep.BootID = sysctlString(ctx, "kern.bootsessionuuid")

	if load := sysctlString(ctx, "vm.loadavg"); load != "" {
		trimmed := strings.Trim(load, "{} ")
		fields := strings.Fields(trimmed)
		if len(fields) >= 3 {
			rep.Load1, _ = strconv.ParseFloat(fields[0], 64)
			rep.Load5, _ = strconv.ParseFloat(fields[1], 64)
			rep.Load15, _ = strconv.ParseFloat(fields[2], 64)
		}
	}

	if memStr := sysctlString(ctx, "hw.memsize"); memStr != "" {
		if totalBytes, err := strconv.ParseUint(memStr, 10, 64); err == nil && totalBytes > 0 {
			rep.MemTotalGB = float64(totalBytes) / (1024 * 1024 * 1024)
			if availBytes, ok := readDarwinAvailMem(ctx); ok {
				rep.MemAvailGB = float64(availBytes) / (1024 * 1024 * 1024)
				rep.MemAvailRatio = float64(availBytes) / float64(totalBytes)
			}
		}
	}

	switch sysctlString(ctx, "kern.memorystatus_vm_pressure_level") {
	case "1":
		rep.Pressure.Memory = PressureNormal
	case "2":
		rep.Pressure.Memory = PressureElevated
	case "4":
		rep.Pressure.Memory = PressureSevere
	default:
		rep.Pressure.Memory = PressureUnknown
	}

	if used, ok := readDarwinCPUUsed(ctx); ok {
		rep.CPUUsedPercent = used
	}
}

func sysctlString(ctx context.Context, key string) string {
	cmdCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, "sysctl", "-n", key).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func readDarwinAvailMem(ctx context.Context) (uint64, bool) {
	cmdCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, "vm_stat").Output()
	if err != nil {
		return 0, false
	}
	text := string(out)
	var pageSize uint64 = 16384
	if m := darwinPageSizeRe.FindStringSubmatch(text); len(m) == 2 {
		if ps, err := strconv.ParseUint(m[1], 10, 64); err == nil && ps > 0 {
			pageSize = ps
		}
	}
	var freePages, inactivePages, speculativePages, purgeablePages uint64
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
		case "Pages purgeable":
			purgeablePages = n
		}
	}
	avail := (freePages + inactivePages + speculativePages + purgeablePages) * pageSize
	return avail, avail > 0
}

func readDarwinCPUUsed(ctx context.Context) (float64, bool) {
	cmdCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cmdCtx, "top", "-l", "2", "-n", "0", "-s", "1").Output()
	if err != nil {
		return 0, false
	}
	var lastIdle float64
	found := false
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.HasPrefix(line, "CPU usage:") {
			continue
		}
		if m := darwinCPUIdleRe.FindStringSubmatch(line); len(m) == 2 {
			if idle, err := strconv.ParseFloat(m[1], 64); err == nil {
				lastIdle = idle
				found = true
			}
		}
	}
	if !found {
		return 0, false
	}
	used := 100.0 - lastIdle
	if used < 0 {
		used = 0
	} else if used > 100 {
		used = 100
	}
	return used, true
}
