package scaleset

import (
	"slices"
	"strings"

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

func BudgetCapacities(sets []demand, slots, cursor int, place func(set int) bool) []int {
	target := make([]int, len(sets))
	for i, d := range sets {
		target[i] = max(0, d.assigned-d.live-d.exited-d.pending)
		if d.unknown {
			target[i] = d.offered
		}
		slots -= d.live + d.pending
		for range target[i] {
			if place(i) {
				slots--
			}
		}
	}
	for _, hint := range []bool{true, false} {
		for j := range sets {
			i := (cursor + j) % len(sets)
			if slots > 0 && !sets[i].unopened && sets[i].hint == hint && PlanReconcile(sets[i]).reap == 0 && (!sets[i].unknown || target[i] == 0) && place(i) {
				target[i]++
				slots--
			}
		}
	}
	for slots > 0 {
		before := slots
		for j := range sets {
			i := (cursor + j) % len(sets)
			if slots > 0 && sets[i].hint && !sets[i].unknown && PlanReconcile(sets[i]).reap == 0 && place(i) {
				target[i]++
				slots--
			}
		}
		if before == slots {
			break
		}
	}
	return target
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
