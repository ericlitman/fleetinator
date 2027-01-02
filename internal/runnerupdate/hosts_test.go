package runnerupdate

import (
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
		ok    bool
	}{
		{"2.9.0\n\n", 2, true},
		{"!missing\n2.9.0\n", 2, false},
		{"2.9.0\n!missing\n", 2, false},
		{"2.9.0\n", 2, false},
		{"", 1, false},
	} {
		stamps, err := parseStamps(tc.raw, tc.count)
		if (err == nil) != tc.ok || (stamps != nil) != tc.ok {
			t.Errorf("%q: got %v, %v", tc.raw, stamps, err)
		}
	}
}

func TestNextHost(t *testing.T) {
	current := []string{"2.9.0", "2.9.0"}
	old := []string{"2.9.0", "2.8.0"}
	pins := map[string]pin{"linux": {version: "2.9.0"}, "darwin": {version: "2.9.0"}}
	host := func(name string) server.HostStatus {
		return server.HostStatus{
			Config:    registry.HostConfig{Host: name, OS: "linux", CISlots: map[string]int{"ci-linux": 2}},
			Freshness: telemetry.FreshnessFresh, Telemetry: &telemetry.HostReport{CISupervised: true},
		}
	}
	a, b := host("a"), host("b")
	operator, held := a, b
	operator.Drained, operator.DrainReason = true, "disk swap"
	held.Drained, held.DrainReason = true, store.RunnerUpdate
	busy, unknown, stale, other, unsupervised, drained := b, b, b, b, b, b
	busy.ActiveReservations = 5
	unknown.UnknownCount = 1
	stale.Freshness = telemetry.FreshnessStale
	other.Config.OS, other.Config.CISlots = "darwin", map[string]int{"ci-macos": 2}
	unsupervised.Telemetry = &telemetry.HostReport{}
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
		{"unreachable", a, b, nil, current, "", false},
		{"operator hold", operator, b, old, current, "", false},
		{"busy peer", a, busy, old, current, "a", false},
		{"unknown peer", a, unknown, old, current, "", true},
		{"stale peer", a, stale, old, current, "", true},
		{"other pool", a, other, old, current, "", true},
		{"unsupervised peer", a, unsupervised, old, current, "", true},
		{"drained peer", a, drained, old, current, "", true},
	} {
		got, err := nextHost([]server.HostStatus{tc.first, tc.second}, map[string][]string{"a": tc.a, "b": tc.b}, pins)
		if got.Host != tc.want || (err != nil) != tc.blocked {
			t.Errorf("%s: got %q, %v", tc.name, got.Host, err)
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
