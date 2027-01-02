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

const CISlotsDir = ciVolume + "/slots"

var darwinPageSizeRe = regexp.MustCompile(`page size of (\d+) bytes`)

func (c *Collector) collectOS(ctx context.Context, rep *HostReport) {
	var (
		wg         sync.WaitGroup
		errMu      sync.Mutex
		totalBytes uint64
		availBytes uint64
		hasAvail   bool
	)
	recordErr := func(name string, err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if rep.ProbeErrors == nil {
			rep.ProbeErrors = make(map[string]string)
		}
		rep.ProbeErrors[name] = err.Error()
		errMu.Unlock()
	}
	wg.Go(func() {
		v, err := sysctlString(ctx, "kern.bootsessionuuid")
		if err != nil {
			recordErr("bootId", err)
			return
		}
		rep.BootID = v
	})
	wg.Go(func() {
		v, err := sysctlString(ctx, "vm.loadavg")
		if err != nil {
			recordErr("load", err)
			return
		}
		fields := strings.Fields(strings.Trim(v, "{} "))
		if len(fields) < 3 {
			recordErr("load", fmt.Errorf("unexpected vm.loadavg %q", v))
			return
		}
		l1, err1 := strconv.ParseFloat(fields[0], 64)
		l5, err5 := strconv.ParseFloat(fields[1], 64)
		l15, err15 := strconv.ParseFloat(fields[2], 64)
		if err1 != nil || err5 != nil || err15 != nil {
			recordErr("load", fmt.Errorf("parse vm.loadavg %q", v))
			return
		}
		rep.Load1, rep.Load5, rep.Load15 = l1, l5, l15
	})
	wg.Go(func() {
		v, err := sysctlString(ctx, "hw.memsize")
		if err != nil {
			recordErr("memTotal", err)
			return
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			recordErr("memTotal", fmt.Errorf("parse hw.memsize: %w", err))
			return
		}
		totalBytes = n
	})
	wg.Go(func() {
		n, err := readDarwinAvailMem(ctx)
		if err != nil {
			recordErr("vm_stat", err)
			return
		}
		availBytes, hasAvail = n, true
	})
	wg.Go(func() {
		v, err := sysctlString(ctx, "kern.memorystatus_vm_pressure_level")
		if err != nil {
			recordErr("pressure", err)
			rep.Pressure = &PressureSnapshot{Error: err.Error()}
			return
		}
		snap := parseDarwinPressure(v)
		if snap.Error != "" {
			recordErr("pressure", fmt.Errorf("%s", snap.Error))
		}
		rep.Pressure = snap
	})
	wg.Go(func() {
		used, err := readDarwinCPUUsed(ctx)
		if err != nil {
			recordErr("iostat", err)
			return
		}
		rep.CPUUsedPercent = &used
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

func sysctlString(ctx context.Context, key string) (string, error) {
	out, err := exec.CommandContext(ctx, "sysctl", "-n", key).Output()
	if err != nil {
		return "", fmt.Errorf("sysctl %s: %w", key, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func readDarwinAvailMem(ctx context.Context) (uint64, error) {
	out, err := exec.CommandContext(ctx, "vm_stat").Output()
	if err != nil {
		return 0, fmt.Errorf("vm_stat: %w", err)
	}
	text := string(out)
	m := darwinPageSizeRe.FindStringSubmatch(text)
	if m == nil {
		return 0, fmt.Errorf("vm_stat: page size missing")
	}
	pageSize, err := strconv.ParseUint(m[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("vm_stat: parse page size: %w", err)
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
	if avail == 0 {
		return 0, fmt.Errorf("vm_stat: no available pages parsed")
	}
	return avail, nil
}

func readDarwinCPUUsed(ctx context.Context) (float64, error) {
	out, err := exec.CommandContext(ctx, "iostat", "-C", "-n", "0", "-c", "2", "-w", "1").Output()
	if err != nil {
		return 0, fmt.Errorf("iostat: %w", err)
	}
	used, ok := parseDarwinIostatCPU(string(out))
	if !ok {
		return 0, fmt.Errorf("iostat: fewer than two valid CPU samples")
	}
	return used, nil
}
