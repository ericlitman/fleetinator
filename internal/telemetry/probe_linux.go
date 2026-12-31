//go:build linux

package telemetry

import (
	"bufio"
	"context"
	"os"
	"strconv"
	"strings"
	"time"
)

func (c *Collector) collectOS(ctx context.Context, rep *HostReport) {
	if raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil {
		rep.BootID = strings.TrimSpace(string(raw))
	}
	if used, ok := c.sampleLinuxCPU(ctx); ok {
		rep.CPUUsedPercent = used
	}
	if raw, err := os.ReadFile("/proc/loadavg"); err == nil {
		fields := strings.Fields(string(raw))
		if len(fields) >= 3 {
			rep.Load1, _ = strconv.ParseFloat(fields[0], 64)
			rep.Load5, _ = strconv.ParseFloat(fields[1], 64)
			rep.Load15, _ = strconv.ParseFloat(fields[2], 64)
		}
	}
	if totalGB, availGB, ok := readLinuxMem(); ok {
		rep.MemTotalGB = totalGB
		rep.MemAvailGB = availGB
		if totalGB > 0 {
			rep.MemAvailRatio = availGB / totalGB
		}
	}
	rep.Pressure.CPU = readLinuxPSI("/proc/pressure/cpu")
	rep.Pressure.Memory = readLinuxPSI("/proc/pressure/memory")
	rep.Pressure.IO = readLinuxPSI("/proc/pressure/io")
}

func cpuUsedPercent(prev, curr cpuSample) (float64, bool) {
	var dBusy, dIdle, dIowait uint64
	if curr.busy > prev.busy {
		dBusy = curr.busy - prev.busy
	}
	if curr.idle > prev.idle {
		dIdle = curr.idle - prev.idle
	}
	if curr.iowait > prev.iowait {
		dIowait = curr.iowait - prev.iowait
	}
	dTotal := dBusy + dIdle + dIowait
	if dTotal == 0 {
		return 0, false
	}
	return (float64(dBusy) / float64(dTotal)) * 100.0, true
}

func (c *Collector) sampleLinuxCPU(ctx context.Context) (float64, bool) {
	sample, ok := readLinuxCPU()
	if !ok {
		return 0, false
	}
	c.mu.Lock()
	prev := c.prevCPU
	hadPrev := c.hasPrevCPU
	c.prevCPU = sample
	c.hasPrevCPU = true
	c.mu.Unlock()

	if hadPrev {
		return cpuUsedPercent(prev, sample)
	}

	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return 0, false
	case <-timer.C:
	}
	second, ok := readLinuxCPU()
	if !ok {
		return 0, false
	}
	c.mu.Lock()
	c.prevCPU = second
	c.hasPrevCPU = true
	c.mu.Unlock()
	return cpuUsedPercent(sample, second)
}

func parseLinuxCPULine(line string) (cpuSample, bool) {
	fields := strings.Fields(line)
	if len(fields) < 5 || fields[0] != "cpu" {
		return cpuSample{}, false
	}
	limit := min(len(fields), 9)
	var sample cpuSample
	for i := 1; i < limit; i++ {
		v, err := strconv.ParseUint(fields[i], 10, 64)
		if err != nil {
			continue
		}
		switch i {
		case 4:
			sample.idle = v
		case 5:
			sample.iowait = v
		default:
			sample.busy += v
		}
	}
	return sample, sample.busy+sample.idle+sample.iowait > 0
}

func readLinuxCPU() (cpuSample, bool) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return cpuSample{}, false
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	if !sc.Scan() {
		return cpuSample{}, false
	}
	return parseLinuxCPULine(sc.Text())
}

func readLinuxMem() (totalGB, availGB float64, ok bool) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, 0, false
	}
	defer func() { _ = f.Close() }()
	var totalKB, availKB uint64
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			totalKB = val
		case "MemAvailable:":
			availKB = val
		}
	}
	if totalKB == 0 {
		return 0, 0, false
	}
	return float64(totalKB) / (1024 * 1024), float64(availKB) / (1024 * 1024), true
}

func readLinuxPSI(path string) PressureLevel {
	raw, err := os.ReadFile(path)
	if err != nil {
		return PressureUnknown
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "some ") {
			continue
		}
		for _, field := range strings.Fields(line) {
			if v, ok := strings.CutPrefix(field, "avg10="); ok {
				f, err := strconv.ParseFloat(v, 64)
				if err != nil {
					return PressureUnknown
				}
				switch {
				case f >= 50:
					return PressureSevere
				case f >= 15:
					return PressureElevated
				default:
					return PressureNormal
				}
			}
		}
	}
	return PressureUnknown
}
