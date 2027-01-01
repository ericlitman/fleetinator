package scaleset

import (
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/allocator"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
)

func matchesJob(labels, requested []string) bool {
	for _, want := range requested {
		if !slices.ContainsFunc(labels, func(label string) bool { return strings.EqualFold(strings.TrimSpace(label), strings.TrimSpace(want)) }) {
			return false
		}
	}
	return len(requested) > 0
}

func MatchLabels(a, b []string) bool { return matchesJob(a, b) && matchesJob(b, a) }

type demand struct {
	assigned, live, running, pending, exited, offered int
	hint, unknown, unopened                           bool
}

type plan struct {
	spawn, cancel, reap int
}

func PlanReconcile(d demand) plan {
	if d.unknown {
		return plan{}
	}
	need := max(0, d.assigned-d.live-d.exited)
	spawn := min(d.offered, need)
	p := plan{spawn: spawn, cancel: max(0, d.pending+spawn-need)}
	if d.running >= d.assigned && d.exited == 0 && d.pending == 0 {
		p.reap = max(0, d.live-d.running)
	}
	return p
}

func (d demand) idle() bool {
	return !d.unopened && d.assigned == 0 && d.live == 0 && d.pending == 0
}

func (m *Manager) soleHosts(hosts []scorer.Host, sets []demand, target []int, current int) map[string]int {
	sole := make(map[string]int)
	for i, s := range m.sets {
		if i == current || sets[i].unopened || target[i] > 0 {
			continue
		}
		d := scorer.Pick(s.cfg.request(s.id).Resources, hosts)
		if d.Outcome == scorer.OutcomePlaced && !slices.ContainsFunc(d.Candidates[1:], func(c scorer.Candidate) bool { return c.Status == scorer.StatusEligible }) {
			sole[d.Host]++
		}
	}
	return sole
}

func slotTaken(h *scorer.Host, kind string, index int) bool {
	return index > 0 && slices.ContainsFunc(h.Allocations, func(a scorer.Allocation) bool { return a.SlotKind == kind && a.SlotIndex == index })
}

func allocate(h *scorer.Host, req scorer.ResourceVector, index int, now time.Time) {
	h.Allocations = append(h.Allocations, scorer.Allocation{
		SlotKind: req.SlotKind, SlotIndex: index, CPUCores: req.CPUCores, MemGB: req.MemGB,
		NeedsSimulator: req.NeedsSimulator, GrantedAt: now, PendingSample: true,
	})
}

func reusableOffer(rows []store.CIRunner, offers map[string]store.CIRunner, h *scorer.Host, kind string) (store.CIRunner, bool) {
	for _, r := range rows {
		if _, ok := offers[r.LeaseID]; !ok || r.Host != h.Config.Host || r.WorkerState != store.WorkerStarting || r.BootID != h.Report.BootID || r.SlotIndex > h.Config.CISlots[kind] {
			continue
		}
		if !slotTaken(h, kind, r.SlotIndex) {
			return r, true
		}
	}
	return store.CIRunner{}, false
}

func (m *Manager) budget(hosts []scorer.Host, rows [][]store.CIRunner, sets []demand, pending []allocator.Request, now time.Time) (store.CIPlan, []int) {
	p := store.CIPlan{Withdraw: make(map[string]store.CIRunner)}
	queued := make(map[string]int)
	for i, rs := range rows {
		for _, r := range rs {
			switch r.State {
			case "offered":
				p.Withdraw[r.LeaseID] = r
			case "pending":
				queued[r.ReservationID] = i
			}
		}
	}
	hosts = slices.Clone(hosts)
	byName := make(map[string]int, len(hosts))
	for i, h := range hosts {
		byName[h.Config.Host] = i
		hosts[i].Allocations = slices.DeleteFunc(slices.Clone(h.Allocations), func(a scorer.Allocation) bool { _, ok := p.Withdraw[a.LeaseID]; return ok })
	}
	target := make([]int, len(sets))
	next := m.cursor
	var probeFleet []scorer.Host
	place := func(i int, assigned bool) bool {
		s := m.sets[i]
		req := s.cfg.request(s.id)
		d := scorer.Pick(req.Resources, hosts)
		if d.Outcome != scorer.OutcomePlaced {
			if probeFleet == nil && assigned && d.Outcome == scorer.OutcomeQueued {
				req.Decision = d
				p.Offers = append(p.Offers, req)
			}
			return false
		}
		var sole map[string]int
		if len(d.Candidates) > 1 && d.Candidates[1].Status == scorer.StatusEligible {
			sole = m.soleHosts(hosts, sets, target, i)
		}
		var lease string
		for _, c := range d.Candidates {
			if c.Status != scorer.StatusEligible {
				break
			}
			if sole[c.Host] > sole[d.Host] {
				continue
			}
			if sole[c.Host] < sole[d.Host] {
				d.Host, d.SlotIndex, d.Score, lease = c.Host, c.SlotIndex, c.Score, ""
			}
			if lease == "" {
				if r, ok := reusableOffer(rows[i], p.Withdraw, &hosts[byName[c.Host]], req.Resources.SlotKind); ok {
					d.Host, d.SlotIndex, lease = r.Host, r.SlotIndex, r.LeaseID
				}
			}
		}
		idx := byName[d.Host]
		allocate(&hosts[idx], req.Resources, d.SlotIndex, now)
		target[i]++
		if assigned {
			next = (i + 1) % len(sets)
			if probeFleet != nil {
				return true
			}
		} else if probeFleet != nil {
			allocate(&probeFleet[idx], req.Resources, d.SlotIndex, now)
		}
		if lease != "" {
			delete(p.Withdraw, lease)
		} else {
			req.Decision = d
			p.Offers = append(p.Offers, req)
		}
		return true
	}
	assign := func(requests []allocator.Request) {
		p.Queue, hosts = allocator.Plan(requests, hosts, now, m.agingRate)
		for _, q := range p.Queue {
			if i, ok := queued[q.Request.ID]; ok && q.Decision.Outcome == scorer.OutcomePlaced {
				target[i]++
				next = (i + 1) % len(sets)
			}
		}
		for j := range sets {
			i := (m.cursor + j) % len(sets)
			d := sets[i]
			if !d.unopened && !d.unknown {
				for range d.assigned - d.live - d.exited - d.pending {
					place(i, true)
				}
			}
		}
	}
	var ci, aheadOfAssignments, behindAssignments []allocator.Request
	for _, r := range pending {
		if _, ok := queued[r.ID]; ok {
			ci = append(ci, r)
		}
		if allocator.EffectivePriority(r.BasePriority, now.Sub(r.CreatedAt), m.agingRate) <= store.CIPriority {
			aheadOfAssignments = append(aheadOfAssignments, r)
		} else {
			behindAssignments = append(behindAssignments, r)
		}
	}
	probes := func(idleOnly bool) {
		for _, hint := range []bool{true, false} {
			for j := range sets {
				i := (next + j) % len(sets)
				d := sets[i]
				if d.unopened || d.hint != hint || PlanReconcile(d).reap > 0 || idleOnly && !d.idle() {
					continue
				}
				count := 1
				if d.unknown && !idleOnly {
					count = max(1, d.offered)
				}
				if d.idle() {
					count -= target[i]
				}
				for range count {
					if !place(i, false) {
						break
					}
				}
				if !idleOnly && d.idle() && target[i] == 0 {
					s := m.sets[i]
					p.UnfilledProbes = append(p.UnfilledProbes, allocator.Request{Resources: s.cfg.request(s.id).Resources})
				}
			}
		}
	}
	if len(ci) < len(aheadOfAssignments) && slices.ContainsFunc(sets, demand.idle) {
		probeFleet = hosts
		assign(ci)
		probes(true)
		hosts, probeFleet = probeFleet, nil
		for i, d := range sets {
			if !d.idle() {
				target[i] = 0
			}
		}
		next = m.cursor
	}
	assign(aheadOfAssignments)
	if len(behindAssignments) > 0 {
		probes(true)
		var queue []allocator.Placement
		queue, hosts = allocator.Plan(behindAssignments, hosts, now, m.agingRate)
		p.Queue = append(p.Queue, queue...)
	}
	probes(false)
	for more := true; more; {
		more = false
		for j := range sets {
			i := (next + j) % len(sets)
			d := sets[i]
			if d.hint && !d.unopened && !d.unknown && PlanReconcile(d).reap == 0 && place(i, false) {
				more = true
			}
		}
	}
	return p, target
}

func summarize(rows []store.CIRunner, assigned int, hint bool) demand {
	d := demand{assigned: assigned, hint: hint}
	for _, r := range rows {
		switch r.State {
		case "pending":
			d.pending++
		case "offered":
			d.offered++
		case "exited", "exitedPendingAck":
			d.exited++
		case "issuing", "starting", "running":
			d.live++
			if r.State == "running" {
				d.running++
			}
		}
	}
	return d
}
