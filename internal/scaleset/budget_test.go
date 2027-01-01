package scaleset

import (
	"slices"
	"testing"

	"github.com/ericlitman/fleetinator/internal/store"
)

func TestBudgetCapacities(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sets          []demand
		slots, cursor int
		want          []int
		unplaceable   []int
	}{
		{"unknown statistics keep offers", []demand{{offered: 2, live: 1, unknown: true}}, 4, 0, []int{2}, nil},
		{"withdraw before reap", []demand{{offered: 1, live: 1, hint: true}}, 2, 0, []int{0}, nil},
		{"no slots", []demand{{}, {}}, 0, 0, []int{0, 0}, nil},
		{"one probe each", []demand{{}, {}}, 6, 0, []int{1, 1}, nil},
		{"rotate scarce slot", []demand{{offered: 1}, {}}, 1, 1, []int{0, 1}, nil},
		{"hint precedes probe", []demand{{}, {hint: true}}, 1, 0, []int{0, 1}, nil},
		{"hint keeps other probe", []demand{{hint: true}, {}}, 4, 1, []int{3, 1}, nil},
		{"occupied slot", []demand{{live: 1, assigned: 1}, {hint: true}}, 2, 0, []int{0, 1}, nil},
		{"unfilled assignments before hints", []demand{{assigned: 2}, {hint: true}}, 2, 1, []int{2, 0}, nil},
		{"unplaceable probe yields the slot", []demand{{}, {offered: 1}}, 1, 0, []int{0, 1}, []int{0}},
		{"unplaceable hint yields the slot", []demand{{hint: true}, {}}, 1, 0, []int{0, 1}, []int{0}},
		{"unplaceable assignment leaves the slot", []demand{{assigned: 1}, {offered: 1}}, 1, 0, []int{1, 1}, []int{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			place := func(set int) bool { return !slices.Contains(tc.unplaceable, set) }
			if got := BudgetCapacities(tc.sets, tc.slots, tc.cursor, place); !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPlanReconcile(t *testing.T) {
	for _, tc := range []struct {
		name     string
		assigned int
		states   []string
		want     plan
	}{
		{"promote existing offer", 1, []string{"offered"}, plan{spawn: 1}},
		{"unknown spawn", 1, []string{"issuing", "offered"}, plan{}},
		{"surplus pending behind an offer", 1, []string{"offered", "pending"}, plan{spawn: 1, cancel: 1}},
		{"pending cancellation", 0, []string{"pending", "starting"}, plan{cancel: 1}},
		{"defer until pickup", 1, []string{"starting", "starting"}, plan{}},
		{"idle surplus", 1, []string{"running", "starting"}, plan{reap: 1}},
		{"completion while cleaning", 1, []string{"cleaning", "offered"}, plan{spawn: 1}},
		{"exit awaiting completion", 1, []string{"exitedPendingAck", "offered"}, plan{}},
		{"local exit before broker", 2, []string{"exited", "offered", "offered"}, plan{spawn: 1}},
		{"replayed completion", 0, []string{"cleaning", "reaping", "running"}, plan{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []store.CIRunner
			for _, state := range tc.states {
				rows = append(rows, store.CIRunner{State: state})
			}
			if got := PlanReconcile(summarize(rows, tc.assigned, false)); got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestMatchLabels(t *testing.T) {
	labels := []string{"linux", "linux-test"}
	for _, tc := range []struct {
		requested    []string
		equal, match bool
	}{
		{[]string{"LINUX-Test", "linux"}, true, true},
		{[]string{"linux-test"}, false, true},
		{[]string{"linux", "linux-extra"}, false, false},
		{nil, false, false},
	} {
		if MatchLabels(labels, tc.requested) != tc.equal || matchesJob(labels, tc.requested) != tc.match {
			t.Errorf("unexpected label match for %v", tc.requested)
		}
	}
}
