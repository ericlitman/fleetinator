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
	Disks   []telemetry.DiskVolume
}

func check(problem bool) reading {
	if problem {
		return bad
	}
	return clear
}

func freshDisks(h scorer.Host) []telemetry.DiskVolume {
	if h.Freshness != telemetry.FreshnessFresh || h.Report == nil {
		return nil
	}
	return h.Report.Disks
}

func low(d telemetry.DiskVolume) bool { return d.FreeGB < 40 }

func disk(disks []telemetry.DiskVolume) reading {
	if len(disks) == 0 {
		return unknown
	}
	return check(slices.ContainsFunc(disks, low))
}

func Conditions(s Snapshot) []Condition {
	var out []Condition
	pools := make(map[string][]scorer.ResourceVector)
	for _, set := range s.Sets {
		out = append(out, Condition{"fleetinator:scaleset-deaf:" + set.Name, check(set.Scale.Deaf), "No successful poll for " + set.Name + " in five minutes", nil})
		kind := set.Request.SlotKind
		pools[kind] = append(pools[kind], set.Request)
	}
	for _, h := range s.Hosts {
		for kind, count := range h.Config.CISlots {
			if _, ok := pools[kind]; ok || count == 0 {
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
		host, disks := h.Config.Host, freshDisks(h)
		out = append(out,
			Condition{"fleetinator:agent-silent:" + host, check(h.Freshness != telemetry.FreshnessFresh), "No fresh telemetry from " + host, nil},
			Condition{"fleetinator:disk-low:" + host, disk(disks), "Less than 40 GiB free on " + host, disks})
	}
	for _, kind := range slices.Sorted(maps.Keys(pools)) {
		unserved := slices.ContainsFunc(pools[kind], func(req scorer.ResourceVector) bool {
			return !slices.ContainsFunc(s.Hosts, func(h scorer.Host) bool {
				return h.Config.AlwaysOn && scorer.Serving(req, h)
			})
		})
		out = append(out, Condition{"fleetinator:pool-empty:" + kind, check(unserved), "No always-on host can serve some " + kind + " requests", nil})
	}
	return out
}

type State struct {
	Reading           reading
	Since, Opened     time.Time
	Resolved, Sending bool
	LowVolumes        []string
}

type Action string

const (
	page    Action = "page"
	resolve Action = "resolve"
	remind  Action = "remind"
)

func Step(s State, c Condition, now time.Time) (State, Action) {
	for _, d := range c.Disks {
		s.LowVolumes = slices.DeleteFunc(slices.Clone(s.LowVolumes), func(path string) bool { return path == d.Path })
		if low(d) {
			s.LowVolumes = append(s.LowVolumes, d.Path)
		}
	}
	if c.Reading == clear && len(s.LowVolumes) > 0 {
		c.Reading = unknown
	}
	if c.Reading != s.Reading {
		s.Reading, s.Since = c.Reading, now
	}
	if s.Sending {
		return s, ""
	}
	elapsed := now.Sub(s.Since)
	switch c.Reading {
	case bad:
		if s.Opened.IsZero() && elapsed >= time.Minute {
			s.Sending = true
			return s, page
		}
		if !s.Opened.IsZero() && now.Sub(s.Opened) >= 4*time.Hour {
			s.Sending = true
			return s, remind
		}
	case clear:
		if !s.Resolved && elapsed >= 5*time.Minute {
			s.Sending = true
			return s, resolve
		}
	}
	return s, ""
}
