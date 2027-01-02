package health

import (
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/sandbox"
	"github.com/ericlitman/fleetinator/internal/scaleset"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func TestConditions(t *testing.T) {
	linux := scorer.Host{Config: registry.HostConfig{Host: "a", OS: "linux", AlwaysOn: true, Weight: 1, Containers: true, Capabilities: []string{"runsc"}, CISlots: map[string]int{"ci-linux": 1, "unfret-linux": 1}, TotalCPUCores: 4, TotalMemGB: 8}, Freshness: telemetry.FreshnessFresh,
		Report: &telemetry.HostReport{BootID: "boot", CISupervised: true, RunscReady: true, Disks: []telemetry.DiskVolume{{Path: sandbox.VolumeRoot, FreeGB: 52}, {Path: "/", FreeGB: 40}}}}
	mac := linux
	mac.Config.OS = "darwin"
	mac.Config.CISlots = map[string]int{"ci-macos": 1, "unfret-mac": 1}
	mac.Report = &telemetry.HostReport{BootID: "boot", CISupervised: true, Simlock: &telemetry.SimlockStatus{MaxRunning: 2, Running: 2}, Disks: []telemetry.DiskVolume{{Path: "/Volumes/CI", FreeGB: 40}}}
	stale := linux
	stale.Freshness = telemetry.FreshnessStale
	laptop := linux
	laptop.Config.AlwaysOn = false
	laptop.Config.CISlots = nil
	laptop.Report = &telemetry.HostReport{Disks: []telemetry.DiskVolume{{FreeGB: 5}}}
	low := linux
	low.Report = &telemetry.HostReport{BootID: "boot", CISupervised: true, RunscReady: true, Disks: []telemetry.DiskVolume{{Path: sandbox.VolumeRoot, FreeGB: 52}, {Path: "/", FreeGB: 39.9}}}
	disabled := linux
	disabled.Config.CISlots = map[string]int{"ci-linux": 1, "unfret-linux": 0}
	for _, report := range []*telemetry.HostReport{linux.Report, mac.Report, low.Report} {
		report.CPUUsedPercent = new(1.0)
		report.MemAvailRatio = new(0.5)
		report.MemAvailGB = new(4.0)
	}
	req := scaleset.CIResources("linux")
	req.CPUCores = 8
	set := scaleset.Snapshot{Name: "build", Request: req, Scale: scaleset.Scale{Deaf: true}}
	small := scaleset.Snapshot{Name: "small", Request: scaleset.CIResources("linux")}
	for _, tc := range []struct {
		name string
		snap Snapshot
		want map[string]reading
	}{
		{"exact floor", Snapshot{Hosts: []scorer.Host{linux}}, map[string]reading{"agent-silent:a": clear, "disk-low:a": clear, "pool-empty:ci-linux": clear, "pool-empty:unfret-linux": clear}},
		{"busy Mac", Snapshot{Hosts: []scorer.Host{mac}}, map[string]reading{"agent-silent:a": clear, "disk-low:a": clear, "pool-empty:ci-macos": clear, "pool-empty:unfret-mac": clear}},
		{"stale", Snapshot{Hosts: []scorer.Host{stale}}, map[string]reading{"agent-silent:a": bad, "disk-low:a": unknown, "pool-empty:ci-linux": bad, "pool-empty:unfret-linux": bad}},
		{"second volume", Snapshot{Hosts: []scorer.Host{low}}, map[string]reading{"agent-silent:a": clear, "disk-low:a": bad, "pool-empty:ci-linux": bad, "pool-empty:unfret-linux": clear}},
		{"laptop", Snapshot{Hosts: []scorer.Host{laptop}}, nil},
		{"configured without hosts", Snapshot{Sets: []scaleset.Snapshot{set}}, map[string]reading{"pool-empty:ci-linux": bad, "scaleset-deaf:build": bad}},
		{"requires eight cores", Snapshot{[]scorer.Host{linux}, []scaleset.Snapshot{set}}, map[string]reading{"agent-silent:a": clear, "disk-low:a": clear, "pool-empty:ci-linux": bad, "pool-empty:unfret-linux": clear, "scaleset-deaf:build": bad}},
		{"zero-count slot", Snapshot{Hosts: []scorer.Host{disabled}}, map[string]reading{"agent-silent:a": clear, "disk-low:a": clear, "pool-empty:ci-linux": clear}},
		{"smaller set masks larger set", Snapshot{[]scorer.Host{linux}, []scaleset.Snapshot{small, set}}, map[string]reading{"agent-silent:a": clear, "disk-low:a": clear, "pool-empty:ci-linux": bad, "pool-empty:unfret-linux": clear, "scaleset-deaf:small": clear, "scaleset-deaf:build": bad}},
	} {
		got := map[string]reading{}
		cs := Conditions(tc.snap)
		for _, c := range cs {
			got[c.Key] = c.Reading
		}
		want := map[string]reading{}
		for k, v := range tc.want {
			want["fleetinator:"+k] = v
		}
		if len(cs) != len(want) || !maps.Equal(got, want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, want)
		}
	}
}

func TestStep(t *testing.T) {
	now := time.Unix(100000, 0)
	start := now.Add(-time.Minute)
	recovery := now.Add(-5 * time.Minute)
	opened := now.Add(-4 * time.Hour)
	for _, tc := range []struct {
		name   string
		state  State
		input  reading
		action Action
		want   State
	}{
		{"brief outage", State{}, bad, "", State{Reading: bad, Since: now}},
		{"first page", State{Reading: bad, Since: start}, bad, page, State{Reading: bad, Since: start, Sending: true}},
		{"no duplicate", State{Reading: bad, Since: start, Opened: start}, bad, "", State{Reading: bad, Since: start, Opened: start}},
		{"startup cleanup", State{Reading: clear, Since: recovery}, clear, resolve, State{Reading: clear, Since: recovery, Sending: true}},
		{"once", State{Reading: clear, Since: recovery, Resolved: true}, clear, "", State{Reading: clear, Since: recovery, Resolved: true}},
		{"fresh recovery", State{Reading: clear, Since: recovery, Opened: opened}, clear, resolve, State{Reading: clear, Since: recovery, Opened: opened, Sending: true}},
		{"stale interrupts clear", State{Reading: clear, Since: recovery, Opened: opened}, unknown, "", State{Reading: unknown, Since: now, Opened: opened}},
		{"stale interrupts bad", State{Reading: bad, Since: start}, unknown, "", State{Reading: unknown, Since: now}},
		{"flap", State{Reading: clear, Since: start, Opened: recovery}, bad, "", State{Reading: bad, Since: now, Opened: recovery}},
		{"reminder", State{Reading: bad, Since: opened, Opened: opened}, bad, remind, State{Reading: bad, Since: opened, Opened: opened, Sending: true}},
		{"outage during send", State{Reading: clear, Since: recovery, Opened: opened, Sending: true}, bad, "", State{Reading: bad, Since: now, Opened: opened, Sending: true}},
		{"missing low volume pauses recovery", State{Reading: clear, Since: recovery, Opened: opened, LowVolumes: []string{"/Volumes/CI"}}, clear, "", State{Reading: unknown, Since: now, Opened: opened, LowVolumes: []string{"/Volumes/CI"}}},
	} {
		if got, action := Step(tc.state, Condition{Reading: tc.input, Disks: []telemetry.DiskVolume{{Path: "/", FreeGB: 80}}}, now); !reflect.DeepEqual(got, tc.want) || action != tc.action {
			t.Errorf("%s: got %+v %q, want %+v %q", tc.name, got, action, tc.want, tc.action)
		}
	}
}
