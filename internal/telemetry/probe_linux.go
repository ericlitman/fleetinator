//go:build linux

package telemetry

import (
	"bufio"
	"context"
	"os"
	"strconv"
	"strings"
)

func (c *Collector) collectOS(_ context.Context, rep *HostReport) {
	if raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil {
		rep.BootID = strings.TrimSpace(string(raw))
	}
	if sample, ok := readLinuxCPU(); ok {
		if c.hasPrevCPU && sample.total > c.prevCPU.total {
			dTotal := float64(sample.total - c.prevCPU.total)
			dIdle := float64(sample.idle - c.prevCPU.idle)
			used := (1.0 - dIdle/dTotal) * 100.0
			if used < 0 {
				used = 0
			} else if used > 100 {
				used = 100
			}
			rep.CPUUsedPercent = used
		}
		c.prevCPU = sample
		c.hasPrevCPU = true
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
	fields := strings.Fields(sc.Text())
	if len(fields) < 5 || fields[0] != "cpu" {
		return cpuSample{}, false
	}
	var total, idle uint64
	for i := 1; i < len(fields); i++ {
		v, err := strconv.ParseUint(fields[i], 10, 64)
		if err != nil {
			continue
		}
		total += v
		if i == 4 || i == 5 {
			idle += v
		}
	}
	return cpuSample{idle: idle, total: total}, total > 0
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
		return PressureNormal
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "some ") {
			continue
		}
		for _, field := range strings.Fields(line) {
			if v, ok := strings.CutPrefix(field, "avg10="); ok {
				f, err := strconv.ParseFloat(v, 64)
				if err != nil {
					return PressureNormal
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
	return PressureNormal
}
