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

func (m *Manager) unplaced(sets []demand, target []int, current int) (priority, extra []allocator.Request) {
	for i, s := range m.sets {
		d := sets[i]
		if i == current || d.unopened {
			continue
		}
		need := !d.unknown && d.assigned-d.live-d.exited-d.pending > target[i]
		switch {
		case need || d.idle() && target[i] == 0:
			priority = append(priority, allocator.Request{Resources: s.cfg.request(s.id).Resources})
		case target[i] == 0:
			extra = append(extra, allocator.Request{Resources: s.cfg.request(s.id).Resources})
		}
	}
	return priority, extra
}

func slotTaken(h *scorer.Host, kind string, index int) bool {
	return index > 0 && slices.ContainsFunc(h.Allocations, func(a scorer.Allocation) bool { return a.SlotKind == kind && a.SlotIndex == index })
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

func (m *Manager) budget(hosts []scorer.Host, rows [][]store.CIRunner, sets []demand, pending []allocator.Request, now time.Time) (store.CIPlan, []int, [][]slot) {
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
	chosen := make([][]slot, len(sets))
	next := m.cursor
	var ci, ordinary []allocator.Request
	for _, r := range pending {
		if _, ok := queued[r.ID]; ok {
			ci = append(ci, r)
		} else {
			ordinary = append(ordinary, r)
		}
	}
	waiting := ordinary
	place := func(i int, assigned bool) bool {
		s := m.sets[i]
		req := s.cfg.request(s.id)
		d := scorer.Pick(req.Resources, hosts)
		if d.Outcome != scorer.OutcomePlaced {
			if assigned && d.Outcome == scorer.OutcomeQueued {
				req.Decision = d
				p.Offers = append(p.Offers, req)
			}
			return false
		}
		var sole map[string][]int
		if len(d.Candidates) > 1 && d.Candidates[1].Status == scorer.StatusEligible {
			priority, extra := m.unplaced(sets, target, i)
			sole = allocator.SoleHosts(hosts, priority, waiting, extra)
		}
		var lease string
		for _, c := range d.Candidates {
			if c.Status != scorer.StatusEligible {
				break
			}
			order := slices.Compare(sole[c.Host], sole[d.Host])
			if order > 0 {
				continue
			}
			if order < 0 {
				d.Host, d.SlotIndex, d.Score, lease = c.Host, c.SlotIndex, c.Score, ""
			}
			if lease == "" && (!assigned || c.Host == d.Host) {
				if r, ok := reusableOffer(rows[i], p.Withdraw, &hosts[byName[c.Host]], req.Resources.SlotKind); ok {
					d.Host, d.SlotIndex, lease = r.Host, r.SlotIndex, r.LeaseID
				}
			}
		}
		h := &hosts[byName[d.Host]]
		allocator.Allocate(h, req.Resources, d.SlotIndex, now)
		h.Allocations[len(h.Allocations)-1].Offered = !assigned
		target[i]++
		if assigned {
			chosen[i] = append(chosen[i], slot{d.Host, d.SlotIndex})
			next = (i + 1) % len(sets)
		}
		if lease != "" {
			delete(p.Withdraw, lease)
		} else {
			req.Decision = d
			p.Offers = append(p.Offers, req)
		}
		return true
	}
	p.Queue, hosts = allocator.Plan(ci, hosts, now, m.agingRate)
	for _, q := range p.Queue {
		if q.Decision.Outcome == scorer.OutcomePlaced {
			i := queued[q.Request.ID]
			chosen[i] = append(chosen[i], slot{q.Decision.Host, q.Decision.SlotIndex})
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
	waiting = nil
	reserved := make(map[string]bool)
	withoutProbes, _ := allocator.Plan(ordinary, hosts, now, m.agingRate)
	for _, q := range withoutProbes {
		if q.Decision.Outcome != scorer.OutcomePlaced || !q.Request.Resources.Yields() {
			waiting = append(waiting, q.Request)
			continue
		}
		h := &hosts[byName[q.Decision.Host]]
		allocator.Allocate(h, q.Request.Resources, q.Decision.SlotIndex, now)
		h.Allocations[len(h.Allocations)-1].LeaseID = q.Request.ID
		reserved[q.Request.ID] = true
	}
	probes(true)
	for i := range hosts {
		hosts[i].Allocations = slices.DeleteFunc(hosts[i].Allocations, func(a scorer.Allocation) bool { return reserved[a.LeaseID] })
	}
	queue, hosts := allocator.Plan(ordinary, hosts, now, m.agingRate)
	p.Queue = append(p.Queue, queue...)
	waiting = nil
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
	return p, target, chosen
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
