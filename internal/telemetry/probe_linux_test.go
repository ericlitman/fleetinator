//go:build linux

package telemetry

import (
	"path/filepath"
	"testing"
)

func TestParseLinuxCPUExcludesGuestAndClampsIdleDecrease(t *testing.T) {
	line := "cpu  100 20 30 400 50 10 5 15 999 888"
	sample, ok := parseLinuxCPULine(line)
	if !ok {
		t.Fatal("expected parseLinuxCPULine to succeed")
	}
	if sample.total != 630 || sample.idle != 450 {
		t.Fatalf("expected total=630 idle=450 (excluding guest fields), got total=%d idle=%d", sample.total, sample.idle)
	}

	used, ok := cpuUsedPercent(cpuSample{idle: 500, total: 1000}, cpuSample{idle: 490, total: 1100})
	if !ok || used != 100.0 {
		t.Fatalf("expected decreasing idle counter to report 100%% instead of underflowing, got ok=%v used=%f", ok, used)
	}

	if level := readLinuxPSI(filepath.Join(t.TempDir(), "missing")); level != PressureUnknown {
		t.Fatalf("expected missing PSI file to report PressureUnknown, got %q", level)
	}
}
