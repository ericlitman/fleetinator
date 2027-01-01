//go:build linux

package telemetry

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

func (c *Collector) collectOS(ctx context.Context, rep *HostReport) {
	if raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil {
		rep.BootID = strings.TrimSpace(string(raw))
	}
	if used, ok := c.sampleLinuxCPU(ctx); ok {
		rep.CPUUsedPercent = &used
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
		ratio := availGB / totalGB
		rep.MemTotalGB = &totalGB
		rep.MemAvailGB = &availGB
		rep.MemAvailRatio = &ratio
	}
	rep.Pressure = readLinuxPressure("/proc/pressure")
	if c.SuperviseCI {
		home, _ := os.UserHomeDir()
		var a, b unix.Stat_t
		if unix.Stat(home, &a) != nil || unix.Stat(CISlotsDir, &b) != nil || a.Dev != b.Dev {
			volumes := collectDisks([]string{CISlotsDir})
			if len(volumes) == 0 {
				rep.Disks = nil
			} else {
				rep.Disks = append(rep.Disks, volumes...)
			}
		}
		if err := dockerPing(ctx); err != nil {
			rep.DockerError = err.Error()
		}
	}
}

const CISlotsDir = "/var/lib/fleetinator/ci-slots"

func dockerPing(ctx context.Context) error {
	client := http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", "/var/run/docker.sock")
		},
	}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/_ping", nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("docker ping returned %d", res.StatusCode)
	}
	return nil
}

const systemdOOMDDefaultPressureLimit = 60

func readLinuxPressure(dir string) *PressureSnapshot {
	snap := &PressureSnapshot{}
	for _, resource := range []struct {
		name    string
		reading **PressureReading
	}{{"cpu", &snap.CPU}, {"memory", &snap.Memory}, {"io", &snap.IO}} {
		raw, err := os.ReadFile(filepath.Join(dir, resource.name))
		if err != nil {
			snap.Error = err.Error()
			return snap
		}
		if *resource.reading, err = parseLinuxPressure(string(raw)); err != nil {
			snap.Error = fmt.Sprintf("parse %s pressure: %v", resource.name, err)
			return snap
		}
	}
	snap.Level = classifyLinuxPressure(*snap.CPU, *snap.Memory, *snap.IO)
	return snap
}

func classifyLinuxPressure(readings ...PressureReading) PressureLevel {
	level := PressureNormal
	for _, r := range readings {
		if r.FullAvg10 >= systemdOOMDDefaultPressureLimit {
			return PressureSevere
		}
		if r.SomeAvg10 >= systemdOOMDDefaultPressureLimit {
			level = PressureElevated
		}
	}
	return level
}

func parseLinuxPressure(raw string) (*PressureReading, error) {
	var reading PressureReading
	hasSome := false
	for line := range strings.Lines(raw) {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, ok := strings.CutPrefix(fields[1], "avg10=")
		if !ok {
			return nil, fmt.Errorf("unexpected line %q", strings.TrimSpace(line))
		}
		avg10, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, err
		}
		switch fields[0] {
		case "some":
			reading.SomeAvg10 = avg10
			hasSome = true
		case "full":
			reading.FullAvg10 = avg10
		}
	}
	if !hasSome {
		return nil, errors.New("missing some avg10")
	}
	return &reading, nil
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
	prev := c.prevCPU
	hadPrev := c.hasPrevCPU
	c.prevCPU = sample
	c.hasPrevCPU = true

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
	c.prevCPU = second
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
	hasAvail := false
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
			hasAvail = true
		}
	}
	if totalKB == 0 || !hasAvail {
		return 0, 0, false
	}
	return float64(totalKB) / (1024 * 1024), float64(availKB) / (1024 * 1024), true
}
