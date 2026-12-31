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

// Plan runs one dispatch pass. It returns a decision for every pending request in effective-priority order, and the hosts with the grants and holds of the pass.
// A request that waits for shared capacity holds the hosts whose allocations it waits for until the pass ends.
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
		d := scorer.Pick(req.Resources, hosts)
		plan[i].Decision = d
		switch d.Outcome {
		case scorer.OutcomePlaced:
			h := byName[d.Host]
			h.Allocations = append(h.Allocations, scorer.Allocation{
				WorktreePath:   req.WorktreePath,
				SlotKind:       req.Resources.SlotKind,
				SlotIndex:      d.SlotIndex,
				CPUCores:       req.Resources.CPUCores,
				MemGB:          req.Resources.MemGB,
				NeedsSimulator: req.Resources.NeedsSimulator,
				GrantedAt:      now,
				PendingSample:  true,
			})
		case scorer.OutcomeQueued:
			for _, c := range d.Candidates {
				if h := byName[c.Host]; c.Status == scorer.StatusFull && len(h.Allocations) > 0 {
					h.Held = true
				}
			}
		}
	}
	return plan, hosts
}
