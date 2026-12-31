package allocator

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func ptr[T any](v T) *T { return &v }

func idleHost() scorer.Host {
	return scorer.Host{
		Config: registry.HostConfig{
			Host: "linux-1", OS: "linux", AlwaysOn: true, Weight: 100, SingleCore: 1, MultiCore: 1,
			TotalCPUCores: 16, TotalMemGB: 64, CapacityUnits: 4, HeavyRunSlots: 4,
		},
		Freshness: telemetry.FreshnessFresh,
		Report: &telemetry.HostReport{
			CPUUsedPercent: ptr(0.0), MemAvailRatio: ptr(1.0), MemAvailGB: ptr(64.0),
			Disks: []telemetry.DiskVolume{{Path: "/", FreeGB: 100}},
		},
	}
}

func TestLowestPrioritySchedulesUnderContinuousHighestPriorityLoad(t *testing.T) {
	const (
		jobTicks        = 4
		arrivalsPerTick = 2
		hostCores       = 16
		highCores       = 4
	)
	type job struct {
		allocation scorer.Allocation
		endTick    int
	}
	epoch := time.Unix(0, 0)
	rng := rand.New(rand.NewPCG(1, 2))
	for range 50 {
		agingRate := 0.02 + rng.Float64()
		overtakeTick := float64(LowestPriority-HighestPriority) / agingRate
		maxTicks := int(arrivalsPerTick*overtakeTick) + 3*jobTicks

		pending := []Request{{ID: "low", BasePriority: LowestPriority, CreatedAt: epoch, Resources: scorer.ResourceVector{CPUCores: hostCores}}}
		var running []job
		started := false
		for tick := 0; tick <= maxTicks && !started; tick++ {
			now := epoch.Add(time.Duration(tick) * time.Second)
			for i := range arrivalsPerTick {
				pending = append(pending, Request{
					ID: fmt.Sprintf("high-%d-%d", tick, i), BasePriority: HighestPriority, CreatedAt: now,
					Resources: scorer.ResourceVector{CPUCores: highCores},
				})
			}
			running = slices.DeleteFunc(running, func(j job) bool { return j.endTick <= tick })
			host := idleHost()
			for _, j := range running {
				host.Allocations = append(host.Allocations, j.allocation)
			}
			plan := Plan(pending, []scorer.Host{host}, now, agingRate)
			pending = pending[:0]
			for _, p := range plan {
				if p.Decision.Outcome != scorer.OutcomePlaced {
					pending = append(pending, p.Request)
					continue
				}
				started = started || p.Request.ID == "low"
				running = append(running, job{scorer.Allocation{CPUCores: p.Request.Resources.CPUCores}, tick + jobTicks})
			}
		}
		if !started {
			t.Fatalf("aging rate %v: the lowest-priority request did not start within %d ticks", agingRate, maxTicks)
		}
	}
}

func TestPlanOrderingAndHolds(t *testing.T) {
	now := time.Unix(100, 0)
	request := func(id string, priority int, waited time.Duration, cores float64, slotKind string) Request {
		return Request{ID: id, BasePriority: priority, CreatedAt: now.Add(-waited), Resources: scorer.ResourceVector{CPUCores: cores, SlotKind: slotKind}}
	}
	host := func(usedCores float64) scorer.Host {
		h := idleHost()
		h.Config.CISlots = map[string]int{"ci-linux": 1}
		h.Report.BootID = "boot-1"
		h.Allocations = []scorer.Allocation{{CPUCores: usedCores, SlotKind: "ci-linux", SlotIndex: 1}}
		return h
	}
	for name, tc := range map[string]struct {
		usedCores float64
		pending   []Request
		want      map[string]scorer.Outcome
		order     []string
	}{
		"priority then age then ID": {0, []Request{request("c", 2, 0, 0, ""), request("b", 1, 0, 0, ""), request("a", 1, 0, 0, ""), request("old", 5, 50*time.Second, 0, "")},
			map[string]scorer.Outcome{"old": scorer.OutcomePlaced, "a": scorer.OutcomePlaced, "b": scorer.OutcomePlaced, "c": scorer.OutcomeQueued}, []string{"old", "a", "b", "c"}},
		"smaller later request cannot skip a request waiting for the same capacity": {8, []Request{request("big", 1, 0, 12, ""), request("small", 5, 0, 1, "")},
			map[string]scorer.Outcome{"big": scorer.OutcomeQueued, "small": scorer.OutcomeQueued}, []string{"big", "small"}},
		"a full slot kind does not block other work": {8, []Request{request("ci", 1, 0, 1, "ci-linux"), request("small", 5, 0, 1, "")},
			map[string]scorer.Outcome{"ci": scorer.OutcomeQueued, "small": scorer.OutcomePlaced}, []string{"ci", "small"}},
		"an impossible request is rejected and blocks nothing": {8, []Request{request("huge", 1, 0, 17, ""), request("small", 5, 0, 1, "")},
			map[string]scorer.Outcome{"huge": scorer.OutcomeRejected, "small": scorer.OutcomePlaced}, []string{"huge", "small"}},
	} {
		t.Run(name, func(t *testing.T) {
			var order []string
			for _, p := range Plan(tc.pending, []scorer.Host{host(tc.usedCores)}, now, 0.1) {
				order = append(order, p.Request.ID)
				if p.Decision.Outcome != tc.want[p.Request.ID] {
					t.Errorf("%s: got %s (%s), want %s", p.Request.ID, p.Decision.Outcome, p.Decision.Reason, tc.want[p.Request.ID])
				}
			}
			if !slices.Equal(order, tc.order) {
				t.Errorf("order = %v, want %v", order, tc.order)
			}
		})
	}
}
