//go:build linux

package telemetry

import (
	"math"
	"os"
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
}

func TestReadLinuxPressure(t *testing.T) {
	const calm = "some avg10=3.90 avg60=0.75 avg300=1.56 total=1\nfull avg10=3.57 avg60=0.69 avg300=1.54 total=1\n"
	for name, tc := range map[string]struct {
		memory  string
		want    PressureLevel
		wantErr bool
	}{
		"normal":     {calm, PressureNormal, false},
		"elevated":   {"some avg10=60.00 avg60=0 avg300=0 total=1\nfull avg10=59.99 avg60=0 avg300=0 total=1\n", PressureElevated, false},
		"severe":     {"some avg10=80.00 avg60=0 avg300=0 total=1\nfull avg10=60.00 avg60=0 avg300=0 total=1\n", PressureSevere, false},
		"unreadable": {"some total=1\n", "", true},
		"empty":      {"", "", true},
	} {
		dir := t.TempDir()
		for file, content := range map[string]string{"cpu": calm, "memory": tc.memory, "io": calm} {
			if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0600); err != nil {
				t.Fatalf("write %s: %v", file, err)
			}
		}
		if snap := readLinuxPressure(dir); snap.Level != tc.want || (snap.Error != "") != tc.wantErr {
			t.Errorf("%s: got %+v", name, snap)
		}
	}
	if snap := readLinuxPressure(t.TempDir()); snap.Level != "" || snap.Error == "" {
		t.Errorf("missing files: got %+v", snap)
	}
}
