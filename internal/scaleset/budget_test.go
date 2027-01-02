package scaleset

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/allocator"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func budgetHost(name string, cores, slots int) scorer.Host {
	return scorer.Host{
		Config:    registry.HostConfig{Host: name, OS: "linux", AlwaysOn: true, Containers: true, Weight: 1, TotalCPUCores: cores, TotalMemGB: 10, CapacityUnits: slots, HeavyRunSlots: 1, CISlots: map[string]int{"ci-linux": slots}},
		Freshness: telemetry.FreshnessFresh,
		Report:    &telemetry.HostReport{BootID: "boot", CISupervised: true, CPUUsedPercent: new(0.0), MemAvailRatio: new(1.0), MemAvailGB: new(8.0), Disks: []telemetry.DiskVolume{{FreeGB: 100}}},
	}
}

func TestBudgetCapacities(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sets          []demand
		slots, cursor int
		want          []int
		unplaceable   []int
		priority      int
		order         []int
	}{
		{"unknown statistics keep offers", []demand{{offered: 2, live: 1, unknown: true}}, 4, 0, []int{2}, nil, 0, nil},
		{"withdraw before reap", []demand{{offered: 1, live: 1, hint: true}}, 2, 0, []int{0}, nil, 0, nil},
		{"no slots", []demand{{}, {}}, 0, 0, []int{0, 0}, nil, 0, nil},
		{"one probe each", []demand{{}, {}}, 6, 0, []int{1, 1}, nil, 0, nil},
		{"rotate scarce slot", []demand{{offered: 1}, {}}, 1, 1, []int{0, 1}, nil, 0, nil},
		{"hint precedes probe", []demand{{}, {hint: true}}, 1, 0, []int{0, 1}, nil, 0, nil},
		{"hint keeps other probe", []demand{{hint: true}, {}}, 4, 1, []int{3, 1}, nil, 0, nil},
		{"occupied slot", []demand{{live: 1, assigned: 1}, {hint: true}}, 2, 0, []int{0, 1}, nil, 0, nil},
		{"unfilled assignments before hints", []demand{{assigned: 2}, {hint: true}}, 2, 1, []int{2, 0}, nil, 0, nil},
		{"unplaceable probe yields the slot", []demand{{}, {offered: 1}}, 1, 0, []int{0, 1}, []int{0}, 0, nil},
		{"unplaceable hint yields the slot", []demand{{hint: true}, {}}, 1, 0, []int{0, 1}, []int{0}, 0, nil},
		{"unplaceable assignment leaves the slot", []demand{{assigned: 1}, {offered: 1}}, 1, 0, []int{0, 1}, []int{0}, 0, nil},
		{"ordinary queue leaves probe", []demand{{offered: 1}}, 1, 0, []int{1}, nil, 1, nil},
		{"new probe before ordinary queue", []demand{{}}, 1, 0, []int{1}, nil, 1, nil},
		{"each idle set gets one before ordinary queue", []demand{{offered: 2, hint: true}, {}}, 2, 0, []int{1, 1}, nil, 1, nil},
		{"ordinary queue takes busy probe before idle probe", []demand{{assigned: 1, live: 1, offered: 1, hint: true}, {}}, 3, 0, []int{0, 1}, nil, 1, nil},
		{"queued CI before idle probe and lower priority work", []demand{{assigned: 1, pending: 1}, {offered: 1}}, 2, 0, []int{1, 1}, nil, 5, nil},
		{"queued CI and idle probe before higher priority work", []demand{{assigned: 1, pending: 1}, {}}, 2, 0, []int{1, 1}, nil, 1, nil},
		{"assignment before lower priority work", []demand{{assigned: 1, offered: 1}}, 1, 0, []int{1}, nil, 5, nil},
		{"hostless pending leaves probe", []demand{{assigned: 1, pending: 1}, {}}, 1, 0, []int{0, 1}, []int{0}, 0, nil},
		{"assignment turns cursor before probes", []demand{{assigned: 1}, {}}, 2, 0, []int{1, 1}, nil, 0, nil},
		{"hint determines placement order", []demand{{}, {hint: true}}, 2, 0, []int{1, 1}, nil, 0, []int{1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			m := Manager{cursor: tc.cursor, agingRate: 1.0 / 60}
			h := budgetHost("host", 8, tc.slots)
			rows := make([][]store.CIRunner, len(tc.sets))
			var pending []allocator.Request
			if tc.priority != 0 {
				pending = append(pending, allocator.Request{ID: "ordinary", BasePriority: tc.priority, CreatedAt: now.Add(-time.Minute), Resources: scorer.ResourceVector{MemGB: 1}})
			}
			for i, d := range tc.sets {
				cfg := setConfig{CPUCores: 1, MemGB: 1}
				if slices.Contains(tc.unplaceable, i) {
					cfg.MemGB = 9
				}
				m.sets = append(m.sets, &scaleSet{id: i + 1, cfg: cfg})
				for k := range d.live + d.offered {
					slot := len(h.Allocations) + 1
					lease := strconv.Itoa(slot)
					h.Allocations = append(h.Allocations, scorer.Allocation{SlotKind: "ci-linux", SlotIndex: slot, LeaseID: lease})
					if k >= d.live {
						rows[i] = append(rows[i], store.CIRunner{WorkerIdentity: telemetry.WorkerIdentity{Host: "host", BootID: "boot", SlotIndex: slot, LeaseID: lease}, State: "offered", WorkerState: store.WorkerStarting, ScaleSetID: i + 1})
					}
				}
				for range d.pending {
					id := strconv.Itoa(len(pending) + 1)
					rows[i] = append(rows[i], store.CIRunner{State: "pending", ReservationID: id})
					pending = append(pending, allocator.Request{ID: id, BasePriority: 3, CreatedAt: now, Resources: cfg.request(i + 1).Resources})
				}
			}
			p, got, _ := m.budget([]scorer.Host{h}, rows, tc.sets, pending, now)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if tc.order != nil {
				var order []int
				for _, r := range p.Offers {
					order = append(order, r.ScaleSetID-1)
				}
				if !slices.Equal(order, tc.order) {
					t.Fatalf("placed %v, want %v", order, tc.order)
				}
			}
		})
	}
}

func TestBudgetHosts(t *testing.T) {
	mac := func(name string, score int) scorer.Host {
		h := budgetHost(name, 8, 1)
		h.Config.OS, h.Config.SingleCore, h.Config.MultiCore = "darwin", score, score
		h.Config.CISlots = map[string]int{"ci-macos": 1}
		h.Report.Disks[0].Path = "/Volumes/CI"
		h.Report.Simlock = &telemetry.SimlockStatus{MaxRunning: 2}
		return h
	}
	for _, tc := range []struct {
		name         string
		hosts        []scorer.Host
		sets         []demand
		memGB        []float64
		ordinary     scorer.ResourceVector
		want         []string
		wantOrdinary string
		wantLaunch   string
		wantWithdraw int
	}{
		{"assignment and idle probe before higher priority work", []scorer.Host{budgetHost("a", 8, 4)}, []demand{{assigned: 1}, {}}, []float64{2, 3}, scorer.ResourceVector{MemGB: 6}, []string{"a", "a"}, "", "a", 0},
		{"last idle probe yields to overflow", []scorer.Host{budgetHost("a", 8, 1)}, []demand{{offered: 1}}, []float64{1}, scorer.ResourceVector{CPUCores: 1, Overflow: "cloud"}, []string{""}, "a", "", 1},
		{"last idle probe yields to retained host", []scorer.Host{budgetHost("a", 8, 1)}, []demand{{offered: 1}}, []float64{1}, scorer.ResourceVector{CPUCores: 8, RetainedHost: "a"}, []string{""}, "a", "", 1},
		{"idle offer relocates in one pass", []scorer.Host{budgetHost("a", 8, 1), budgetHost("b", 8, 1)}, []demand{{offered: 1}}, []float64{1}, scorer.ResourceVector{CPUCores: 1, Overflow: "cloud"}, []string{"b"}, "a", "", 1},
		{"last idle probe leaves room for a whole-host overflow", []scorer.Host{budgetHost("a", 8, 4)}, []demand{{offered: 1}}, []float64{1}, scorer.ResourceVector{CPUCores: 8, Overflow: "cloud"}, []string{""}, "a", "", 1},
		{"idle probe leaves the only host of ordinary work", []scorer.Host{budgetHost("a", 8, 4), budgetHost("b", 4, 4)}, []demand{{offered: 1}}, []float64{1}, scorer.ResourceVector{CPUCores: 8}, []string{"b"}, "a", "", 1},
		{"assignment launches faster Mac before reused probe", []scorer.Host{mac("studio", 1), mac("mini", 2)}, []demand{{offered: 1, assigned: 1}}, []float64{1}, scorer.ResourceVector{CPUCores: 9}, []string{"studiomini"}, "", "mini", 0},
		{"idle probe stays on slower Mac", []scorer.Host{mac("studio", 1), mac("mini", 2)}, []demand{{offered: 1}}, []float64{1}, scorer.ResourceVector{CPUCores: 9}, []string{"studio"}, "", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			m := Manager{agingRate: 1.0 / 60}
			rows := make([][]store.CIRunner, len(tc.sets))
			for i, d := range tc.sets {
				m.sets = append(m.sets, &scaleSet{id: i + 1, cfg: setConfig{OS: tc.hosts[0].Config.OS, CPUCores: 1, MemGB: tc.memGB[i]}})
				for range d.offered {
					h := &tc.hosts[0]
					slot := len(h.Allocations) + 1
					lease := strconv.Itoa(slot)
					h.Allocations = append(h.Allocations, scorer.Allocation{SlotKind: ciKind(h.Config.OS), SlotIndex: slot, LeaseID: lease})
					rows[i] = append(rows[i], store.CIRunner{WorkerIdentity: telemetry.WorkerIdentity{Host: h.Config.Host, BootID: "boot", SlotIndex: slot, LeaseID: lease}, State: "offered", WorkerState: store.WorkerStarting, ScaleSetID: i + 1})
				}
			}
			p, _, chosen := m.budget(tc.hosts, rows, tc.sets, []allocator.Request{{ID: "ordinary", BasePriority: 1, CreatedAt: now, Resources: tc.ordinary}}, now)
			got := make([]string, len(tc.sets))
			for i, rs := range rows {
				for _, r := range rs {
					if _, withdrawn := p.Withdraw[r.LeaseID]; !withdrawn {
						got[i] += r.Host
					}
				}
			}
			for _, r := range p.Offers {
				got[r.ScaleSetID-1] += r.Decision.Host
			}
			if len(p.Withdraw) != tc.wantWithdraw {
				t.Errorf("withdrew %d offers, want %d", len(p.Withdraw), tc.wantWithdraw)
			}
			if tc.wantLaunch != "" {
				for _, offer := range p.Offers {
					if offer.ScaleSetID == 1 {
						rows[0] = append(rows[0], store.CIRunner{State: "offered", WorkerIdentity: telemetry.WorkerIdentity{Host: offer.Decision.Host, SlotIndex: offer.Decision.SlotIndex}})
					}
				}
				prioritizeOffers(rows[0], chosen[0])
				if rows[0][0].Host != tc.wantLaunch {
					t.Errorf("first launch on %s, want %s", rows[0][0].Host, tc.wantLaunch)
				}
			}
			if !slices.Equal(got, tc.want) || p.Queue[0].Decision.Host != tc.wantOrdinary {
				t.Fatalf("got CI on %q and ordinary on %q, want %q and %q", got, p.Queue[0].Decision.Host, tc.want, tc.wantOrdinary)
			}
		})
	}
}

func TestBudgetKeepsPriorityOfYieldingWork(t *testing.T) {
	now := time.Now()
	yields := scorer.ResourceVector{CPUCores: 1, Overflow: "cloud"}
	retained := scorer.ResourceVector{CPUCores: 1, RetainedHost: "a"}
	for _, tc := range []struct {
		name    string
		hosts   []scorer.Host
		busy    float64
		offered int
		first   scorer.ResourceVector
		second  scorer.ResourceVector
		want    [2]scorer.Outcome
	}{
		{"ordinary hold queues a later retained request", []scorer.Host{budgetHost("a", 8, 4)}, 4, 0, scorer.ResourceVector{CPUCores: 6}, retained, [2]scorer.Outcome{scorer.OutcomeQueued, scorer.OutcomeQueued}},
		{"ordinary work takes the last unit before later overflow", []scorer.Host{budgetHost("a", 8, 1)}, 0, 0, scorer.ResourceVector{CPUCores: 1}, yields, [2]scorer.Outcome{scorer.OutcomePlaced, scorer.OutcomeOverflowCloud}},
		{"overflow waits when a probe moves ordinary work to its host", []scorer.Host{budgetHost("a", 8, 1), budgetHost("b", 8, 1)}, 0, 1, scorer.ResourceVector{CPUCores: 1}, yields, [2]scorer.Outcome{scorer.OutcomePlaced, scorer.OutcomeQueued}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Manager{agingRate: 1.0 / 60}
			if tc.busy > 0 {
				tc.hosts[0].Allocations = []scorer.Allocation{{SlotKind: "other", CPUCores: tc.busy, PendingSample: true}}
			}
			var sets []demand
			var rows [][]store.CIRunner
			if tc.offered > 0 {
				m.sets = []*scaleSet{{id: 1, cfg: setConfig{OS: "linux", CPUCores: 1, MemGB: 1}}}
				sets, rows = []demand{{offered: 1}}, [][]store.CIRunner{{{WorkerIdentity: telemetry.WorkerIdentity{Host: "a", BootID: "boot", SlotIndex: 1, LeaseID: "offer"}, State: "offered", WorkerState: store.WorkerStarting, ScaleSetID: 1}}}
				tc.hosts[0].Allocations = []scorer.Allocation{{SlotKind: "ci-linux", SlotIndex: 1, LeaseID: "offer", CPUCores: 1, Offered: true}}
			}
			p, _, _ := m.budget(tc.hosts, rows, sets, []allocator.Request{
				{ID: "first", BasePriority: 1, CreatedAt: now, Resources: tc.first},
				{ID: "second", BasePriority: 5, CreatedAt: now, Resources: tc.second},
			}, now)
			got := make(map[string]scorer.Decision)
			for _, q := range p.Queue {
				got[q.Request.ID] = q.Decision
			}
			if got["first"].Outcome != tc.want[0] || got["second"].Outcome != tc.want[1] {
				t.Errorf("got %s and %s, want %v", got["first"].Outcome, got["second"].Outcome, tc.want)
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
