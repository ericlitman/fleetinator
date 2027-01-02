package runnerupdate

import (
	"slices"
	"testing"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func TestSlotInventory(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		count int
		want  []string
		ok    bool
	}{
		{"2.9.0\n\n", 2, []string{"2.9.0", ""}, true},
		{"!missing\n2.9.0\n", 2, []string{"!missing", "2.9.0"}, false},
		{"2.9.0\n!missing\n", 2, []string{"2.9.0", "!missing"}, false},
		{"2.9.0\n", 2, nil, false},
		{"", 1, nil, false},
	} {
		stamps, err := parseStamps(tc.raw, tc.count)
		if (err == nil) != tc.ok || !slices.Equal(stamps, tc.want) {
			t.Errorf("%q: got %v, %v", tc.raw, stamps, err)
		}
	}
}

func TestNextHost(t *testing.T) {
	current := []string{"2.9.0", "2.9.0"}
	old := []string{"2.9.0", "2.8.0"}
	pins := map[string]pin{"linux": {version: "2.9.0"}, "darwin": {version: "2.9.0"}}
	host := func(name, os, slotKind, volume string) server.HostStatus {
		return server.HostStatus{
			Config: registry.HostConfig{Host: name, OS: os, AlwaysOn: true, Weight: 1, TotalCPUCores: 8, TotalMemGB: 32,
				CapacityUnits: 2, HeavyRunSlots: 1, Containers: os == "linux", CISlots: map[string]int{slotKind: 2}},
			Freshness: telemetry.FreshnessFresh,
			Telemetry: &telemetry.HostReport{CISupervised: true, BootID: "boot", CPUUsedPercent: new(5.0), MemAvailGB: new(16.0), MemAvailRatio: new(0.5),
				Disks: []telemetry.DiskVolume{{Path: volume, FreeGB: 100}}, Simlock: &telemetry.SimlockStatus{MaxRunning: 2}},
		}
	}
	with := func(h server.HostStatus, edit func(*registry.HostConfig, *telemetry.HostReport)) server.HostStatus {
		report := *h.Telemetry
		h.Telemetry = &report
		edit(&h.Config, h.Telemetry)
		return h
	}
	a, b := host("a", "linux", "ci-linux", "/home"), host("b", "linux", "ci-linux", "/home")
	macA, macB := host("a", "darwin", "ci-macos", "/Volumes/CI"), host("b", "darwin", "ci-macos", "/Volumes/CI")
	operator, held := a, b
	operator.Drained, operator.DrainReason = true, "disk swap"
	held.Drained, held.DrainReason = true, store.RunnerUpdate
	unknown, stale, drained := b, b, b
	busy := with(b, func(_ *registry.HostConfig, r *telemetry.HostReport) {
		r.CPUUsedPercent, r.MemAvailRatio = new(100.0), new(0.01)
		r.Pressure = &telemetry.PressureSnapshot{Level: telemetry.PressureSevere}
	})
	busy.ActiveReservations = 5
	busyMac := with(macB, func(_ *registry.HostConfig, r *telemetry.HostReport) {
		r.Simlock = &telemetry.SimlockStatus{Running: 2, MaxRunning: 2}
	})
	unsupervised := with(b, func(_ *registry.HostConfig, r *telemetry.HostReport) { r.CISupervised = false })
	weightless := with(b, func(c *registry.HostConfig, _ *telemetry.HostReport) { c.Weight = 0 })
	dockerless := with(b, func(_ *registry.HostConfig, r *telemetry.HostReport) { r.DockerError = "daemon down" })
	full := with(b, func(_ *registry.HostConfig, r *telemetry.HostReport) {
		r.Disks = []telemetry.DiskVolume{{Path: "/home", FreeGB: 1}}
	})
	unmounted := with(macB, func(_ *registry.HostConfig, r *telemetry.HostReport) {
		r.Disks = []telemetry.DiskVolume{{Path: "/Users/ci", FreeGB: 100}}
	})
	fullMac := with(macB, func(_ *registry.HostConfig, r *telemetry.HostReport) {
		r.Disks = []telemetry.DiskVolume{{Path: "/Volumes/CI", FreeGB: 1}}
	})
	simlockless := with(macB, func(_ *registry.HostConfig, r *telemetry.HostReport) { r.Simlock, r.SimlockError = nil, "probe failed" })
	unknown.UnknownCount = 1
	stale.Freshness = telemetry.FreshnessStale
	drained.Drained = true
	for _, tc := range []struct {
		name          string
		first, second server.HostStatus
		a, b          []string
		want          string
		blocked       bool
	}{
		{"mixed slots", a, b, old, current, "a", false},
		{"unchanged", a, b, current, current, "", false},
		{"revert", a, b, []string{"2.10.0", "2.10.0"}, current, "a", false},
		{"missing stamp", a, b, []string{"", "2.9.0"}, current, "a", false},
		{"resume first", a, held, old, current, "b", false},
		{"resume without peer", operator, held, current, old, "b", false},
		{"held unreachable", a, held, old, nil, "", false},
		{"held missing slot", a, held, old, []string{"!missing", "2.8.0"}, "", false},
		{"missing slot", a, b, []string{"!missing", "2.8.0"}, current, "", false},
		{"unstamped", a, b, []string{"unstamped:2.9.0", "2.9.0"}, current, "a", false},
		{"unreachable", a, b, nil, current, "", false},
		{"operator hold", operator, b, old, current, "", false},
		{"busy peer", a, busy, old, current, "a", false},
		{"unknown peer", a, unknown, old, current, "", true},
		{"stale peer", a, stale, old, current, "", true},
		{"other pool", a, macB, old, current, "", true},
		{"unsupervised peer", a, unsupervised, old, current, "", true},
		{"drained peer", a, drained, old, current, "", true},
		{"zero-weight peer", a, weightless, old, current, "", true},
		{"peer without Docker", a, dockerless, old, current, "", true},
		{"peer with full disk", a, full, old, current, "", true},
		{"macOS peer", macA, macB, old, current, "a", false},
		{"busy macOS peer", macA, busyMac, old, current, "a", false},
		{"macOS peer without CI volume", macA, unmounted, old, current, "", true},
		{"macOS peer with full CI volume", macA, fullMac, old, current, "", true},
		{"macOS peer without simlock", macA, simlockless, old, current, "", true},
	} {
		got, err := nextHost([]server.HostStatus{tc.first, tc.second}, map[string][]string{"a": tc.a, "b": tc.b}, pins)
		if got.Config.Host != tc.want || (err != nil) != tc.blocked {
			t.Errorf("%s: got %q, %v", tc.name, got.Config.Host, err)
		}
	}
}

func TestIdle(t *testing.T) {
	for _, tc := range []struct {
		state store.WorkerState
		idle  bool
	}{
		{"offered", false}, {"issuing", false}, {"reaping", false}, {"starting", false}, {"idle", false}, {"running", false}, {"unknown", false}, {"", false}, {"exited", true}, {"force_released", true},
	} {
		runners := []store.CIRunner{
			{WorkerIdentity: telemetry.WorkerIdentity{Host: "b"}, WorkerState: "running"},
			{WorkerIdentity: telemetry.WorkerIdentity{Host: "a"}, WorkerState: tc.state},
		}
		if idle(runners, "a") != tc.idle {
			t.Errorf("%q: expected idle=%t", tc.state, tc.idle)
		}
	}
}

func TestAlertAction(t *testing.T) {
	for _, tc := range []struct {
		active, complete bool
		want             string
	}{
		{true, true, "page"}, {true, false, "page"}, {false, true, "resolve"}, {false, false, ""},
	} {
		if got := alertAction(tc.active, tc.complete); got != tc.want {
			t.Errorf("%+v: got %q", tc, got)
		}
	}
}
