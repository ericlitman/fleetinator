package health

import (
	"maps"
	"slices"
	"time"

	"github.com/ericlitman/fleetinator/internal/sandbox"
	"github.com/ericlitman/fleetinator/internal/scaleset"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

type Snapshot struct {
	Hosts []scorer.Host
	Sets  []scaleset.Snapshot
}

type reading string

const (
	bad     reading = "bad"
	clear   reading = "clear"
	unknown reading = "unknown"
)

type Condition struct {
	Key     string
	Reading reading
	Message string
}

func check(problem bool) reading {
	if problem {
		return bad
	}
	return clear
}

func disk(h scorer.Host) reading {
	if h.Freshness != telemetry.FreshnessFresh || h.Report == nil || len(h.Report.Disks) == 0 {
		return unknown
	}
	return check(slices.ContainsFunc(h.Report.Disks, func(d telemetry.DiskVolume) bool { return d.FreeGB < 40 }))
}

func Conditions(s Snapshot) []Condition {
	var out []Condition
	pools := make(map[string][]scorer.ResourceVector)
	for _, set := range s.Sets {
		out = append(out, Condition{"fleetinator:scaleset-deaf:" + set.Name, check(set.Scale.Deaf), "No successful poll for " + set.Name + " in five minutes"})
		kind := set.Request.SlotKind
		pools[kind] = append(pools[kind], set.Request)
	}
	for _, h := range s.Hosts {
		for kind := range h.Config.CISlots {
			if _, ok := pools[kind]; ok {
				continue
			}
			var req scorer.ResourceVector
			switch kind {
			case "ci-linux":
				req = scaleset.CIResources("linux")
			case "ci-macos":
				req = scaleset.CIResources("darwin")
			case "unfret-linux":
				req = sandbox.Resources(2, 4, 12)
			case scorer.UnfretMacSlot:
				req = scorer.ResourceVector{WorkloadKind: kind, SlotKind: kind, OS: "darwin", NeedsSimulator: true, CPUCores: 4, MemGB: 8}
			default:
				continue
			}
			pools[kind] = []scorer.ResourceVector{req}
		}
		if !h.Config.AlwaysOn {
			continue
		}
		host := h.Config.Host
		out = append(out,
			Condition{"fleetinator:agent-silent:" + host, check(h.Freshness != telemetry.FreshnessFresh), "No fresh telemetry from " + host},
			Condition{"fleetinator:disk-low:" + host, disk(h), "Less than 40 GiB free on " + host})
	}
	for _, kind := range slices.Sorted(maps.Keys(pools)) {
		serving := slices.ContainsFunc(pools[kind], func(req scorer.ResourceVector) bool {
			return slices.ContainsFunc(s.Hosts, func(h scorer.Host) bool {
				return h.Config.AlwaysOn && scorer.Serving(req, h)
			})
		})
		out = append(out, Condition{"fleetinator:pool-empty:" + kind, check(!serving), "No always-on host can serve " + kind})
	}
	return out
}

type State struct {
	Reading       reading
	Since, Opened time.Time
	Resolved      bool
}

type Action string

const (
	page    Action = "page"
	resolve Action = "resolve"
	remind  Action = "remind"
)

func Step(s State, c Condition, now time.Time) (State, Action) {
	if c.Reading != s.Reading {
		s.Reading, s.Since = c.Reading, now
	}
	elapsed := now.Sub(s.Since)
	switch c.Reading {
	case bad:
		if s.Opened.IsZero() && elapsed >= time.Minute {
			s.Opened, s.Resolved = now, false
			return s, page
		}
		if !s.Opened.IsZero() && now.Sub(s.Opened) >= 4*time.Hour {
			s.Opened = now
			return s, remind
		}
	case clear:
		if !s.Resolved && elapsed >= 5*time.Minute {
			s.Opened, s.Resolved = time.Time{}, true
			return s, resolve
		}
	}
	return s, ""
}
