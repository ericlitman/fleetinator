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

	if totalBytes, err := strconv.ParseUint(sysctlString(ctx, "hw.memsize"), 10, 64); err == nil && totalBytes > 0 {
		totalGB := float64(totalBytes) / (1024 * 1024 * 1024)
		rep.MemTotalGB = &totalGB
		if availBytes, ok := readDarwinAvailMem(ctx); ok {
			availGB := float64(availBytes) / (1024 * 1024 * 1024)
			ratio := availGB / totalGB
			rep.MemAvailGB = &availGB
			rep.MemAvailRatio = &ratio
		}
	}

	if used, ok := readDarwinCPUUsed(ctx); ok {
		rep.CPUUsedPercent = &used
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
	m := darwinPageSizeRe.FindStringSubmatch(text)
	if m == nil {
		return 0, false
	}
	pageSize, err := strconv.ParseUint(m[1], 10, 64)
	if err != nil {
		return 0, false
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
