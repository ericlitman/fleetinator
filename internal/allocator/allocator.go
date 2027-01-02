package allocator

import (
	"cmp"
	"slices"
	"time"

	"github.com/ericlitman/fleetinator/internal/scorer"
)

const (
	HighestPriority = 1
	LowestPriority  = 5
)

type Request struct {
	ID           string
	BasePriority int
	CreatedAt    time.Time
	WorktreePath string
	Resources    scorer.ResourceVector
}

type Placement struct {
	Request           Request
	EffectivePriority float64
	Decision          scorer.Decision
}

func EffectivePriority(basePriority int, waited time.Duration, agingRate float64) float64 {
	return float64(basePriority) - agingRate*waited.Seconds()
}

// Pick scores a request that arrives after every allocation and hold of hosts. A request that idle CI offers give way to queues when it fits without them.
// The grant is the placement that the request takes now, or once the offers are withdrawn.
func Pick(req scorer.ResourceVector, hosts []scorer.Host) (decision, grant scorer.Decision) {
	decision = scorer.Pick(req, hosts)
	if decision.Outcome == scorer.OutcomePlaced || !req.Yields() {
		return decision, decision
	}
	hosts = slices.Clone(hosts)
	for i := range hosts {
		hosts[i].Allocations = slices.DeleteFunc(slices.Clone(hosts[i].Allocations), func(a scorer.Allocation) bool { return a.Offered })
	}
	grant = scorer.Pick(req, hosts)
	if grant.Outcome == scorer.OutcomePlaced {
		decision.Outcome, decision.Reason = scorer.OutcomeQueued, "waits for an idle CI offer on "+grant.Host
	}
	return decision, grant
}

// Allocate adds req to the allocations of h as a grant that the report of h does not show yet.
func Allocate(h *scorer.Host, req scorer.ResourceVector, slotIndex int, now time.Time) {
	h.Allocations = append(h.Allocations, scorer.Allocation{
		SlotKind:       req.SlotKind,
		SlotIndex:      slotIndex,
		CPUCores:       req.CPUCores,
		MemGB:          req.MemGB,
		DiskGB:         req.DiskGB,
		Volume:         req.RequiredVolume,
		NeedsSimulator: req.NeedsSimulator,
		GrantedAt:      now,
		PendingSample:  true,
	})
}

// SoleHosts counts, per host, the requests of each group that only that host can take. Compare two hosts with slices.Compare, which ranks earlier groups first.
func SoleHosts(hosts []scorer.Host, groups ...[]Request) map[string][]int {
	sole := make(map[string][]int)
	for i, requests := range groups {
		for _, r := range requests {
			d := scorer.Pick(r.Resources, hosts)
			if d.Outcome != scorer.OutcomePlaced || len(d.Candidates) > 1 && d.Candidates[1].Status == scorer.StatusEligible {
				continue
			}
			if sole[d.Host] == nil {
				sole[d.Host] = make([]int, len(groups))
			}
			sole[d.Host][i]++
		}
	}
	return sole
}

// Plan runs one dispatch pass. It returns a decision for every pending request in effective-priority order, and the hosts with the grants and holds of the pass.
// A request that waits for shared capacity holds the hosts whose allocations it waits for until the pass ends. A request that waits for an idle CI offer keeps the capacity of its grant.
func Plan(pending []Request, hosts []scorer.Host, now time.Time, agingRate float64) ([]Placement, []scorer.Host) {
	plan := make([]Placement, len(pending))
	for i, r := range pending {
		plan[i] = Placement{Request: r, EffectivePriority: EffectivePriority(r.BasePriority, now.Sub(r.CreatedAt), agingRate)}
	}
	slices.SortFunc(plan, func(a, b Placement) int {
		return cmp.Or(
			cmp.Compare(a.EffectivePriority, b.EffectivePriority),
			a.Request.CreatedAt.Compare(b.Request.CreatedAt),
			cmp.Compare(a.Request.ID, b.Request.ID),
		)
	})

	hosts = slices.Clone(hosts)
	byName := make(map[string]*scorer.Host, len(hosts))
	for i := range hosts {
		hosts[i].Allocations = slices.Clone(hosts[i].Allocations)
		byName[hosts[i].Config.Host] = &hosts[i]
	}
	for i := range plan {
		req := plan[i].Request
		d, grant := Pick(req.Resources, hosts)
		plan[i].Decision = d
		switch {
		case grant.Outcome == scorer.OutcomePlaced:
			Allocate(byName[grant.Host], req.Resources, grant.SlotIndex, now)
		case d.Outcome == scorer.OutcomeQueued:
			for _, c := range d.Candidates {
				if h := byName[c.Host]; c.Status == scorer.StatusFull && len(h.Allocations) > 0 {
					h.Held = true
				}
			}
		}
	}
	return plan, hosts
}
