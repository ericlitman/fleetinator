//go:build linux

package telemetry

import (
	"math"
	"path/filepath"
	"testing"
)

func TestParseLinuxCPUExcludesGuestAndHandlesIowaitDecrease(t *testing.T) {
	line := "cpu  100 20 30 400 50 10 5 15 999 888"
	sample, ok := parseLinuxCPULine(line)
	if !ok {
		t.Fatal("expected parseLinuxCPULine to succeed")
	}
	if sample.busy != 180 || sample.idle != 400 || sample.iowait != 50 {
		t.Fatalf("expected busy=180 idle=400 iowait=50 (excluding guest fields), got %+v", sample)
	}

	used, ok := cpuUsedPercent(
		cpuSample{busy: 100, idle: 400, iowait: 50},
		cpuSample{busy: 180, idle: 420, iowait: 20},
	)
	if !ok || math.Abs(used-80.0) > 1e-9 {
		t.Fatalf("expected iowait decrease with 80 busy and 20 idle ticks to report 80%%, got ok=%v used=%f", ok, used)
	}

	if level := readLinuxPSI(filepath.Join(t.TempDir(), "missing")); level != PressureUnknown {
		t.Fatalf("expected missing PSI file to report PressureUnknown, got %q", level)
	}
}
