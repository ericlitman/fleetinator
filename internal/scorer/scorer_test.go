package scorer

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func ptr[T any](v T) *T { return &v }

func idleHost(name, os string, single, multi int) Host {
	return Host{
		Config: registry.HostConfig{
			Host: name, OS: os, AlwaysOn: true, Weight: 100,
			SingleCore: single, MultiCore: multi,
			TotalCPUCores: 24, TotalMemGB: 64, CapacityUnits: 4, HeavyRunSlots: 4,
			CISlots: map[string]int{"ci-" + os: 2},
		},
		Freshness: telemetry.FreshnessFresh,
		Report: &telemetry.HostReport{
			Host: name, BootID: "boot-1",
			CPUUsedPercent: ptr(0.0), MemAvailRatio: ptr(1.0), MemAvailGB: ptr(64.0),
			Disks: []telemetry.DiskVolume{{Path: "/home/me", FreeGB: 100}, {Path: "/Volumes/CI", FreeGB: 100}},
		},
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestLeasedAndUnleasedCPUAttribution(t *testing.T) {
	leased := Allocation{LeaseID: "lease-1", CPUCores: 4}
	mac := []Allocation{{SlotKind: "unfret-mac", LeaseID: "review", CPUCores: 4}}
	holder := func(slot int, lease, cwd string) telemetry.SlotHolder {
		return telemetry.SlotHolder{Slot: slot, PID: 1, LeaseID: lease, CWD: cwd}
	}
	const perSlot = 24.0 / 4
	for name, tc := range map[string]struct {
		observedCores float64
		allocations   []Allocation
		holders       []telemetry.SlotHolder
		legacySlots   []int
		wantUsed      float64
		wantLeased    int
		wantUnleased  int
	}{
		"leased job running at its reservation counts once": {4, []Allocation{leased}, []telemetry.SlotHolder{holder(1, "lease-1", "/other")}, []int{1}, 4, 1, 0},
		"leased job not yet running keeps its reservation":  {0, []Allocation{leased}, nil, nil, 4, 0, 0},
		"load above the lease is external":                  {10, []Allocation{leased}, nil, nil, 10, 0, 0},
		"idle unleased holder reserves one slot share":      {0, nil, []telemetry.SlotHolder{holder(1, "", "/x")}, nil, perSlot, 0, 1},
		"busy unleased holder is not added to its own load": {9, nil, []telemetry.SlotHolder{holder(1, "", "/x")}, nil, 9, 0, 1},
		"holder of a zero-CPU lease keeps its slot share":   {0, []Allocation{{LeaseID: "batch"}}, []telemetry.SlotHolder{holder(1, "batch", "/x")}, nil, perSlot, 1, 0},
		"duplicate holder counts once":                      {0, nil, []telemetry.SlotHolder{holder(2, "", "/x"), holder(2, "", "/x")}, []int{2}, perSlot, 0, 1},
		"malformed holder is unleased":                      {0, []Allocation{leased}, []telemetry.SlotHolder{{Slot: 1, LeaseID: "lease-1", CWD: "/w/tree", Malformed: true}}, nil, 4 + perSlot, 0, 1},
		"slot from an agent without holders is unleased":    {0, nil, nil, []int{1, 3}, 2 * perSlot, 0, 2},
		"Mac worker without a lease ID":                     {0, mac, []telemetry.SlotHolder{{Slot: 1, Label: "unfret-mac-worker"}}, []int{1}, 4, 1, 0},
		"Mac worker in a report older than the lease":       {0, []Allocation{{SlotKind: "unfret-mac", LeaseID: "review", CPUCores: 4, PendingSample: true}}, []telemetry.SlotHolder{{Slot: 1, Label: "unfret-mac-worker"}}, []int{1}, 4 + perSlot, 0, 1},
		"other heavy job on the Mac":                        {0, mac, []telemetry.SlotHolder{{Slot: 1, Label: "build"}}, nil, 4 + perSlot, 0, 1},
		"explicit lease takes precedence":                   {0, mac, []telemetry.SlotHolder{{Slot: 1, Label: "unfret-mac-worker", LeaseID: "other"}}, nil, 4 + perSlot, 0, 1},
		"Mac worker without a Mac lease":                    {0, []Allocation{leased}, []telemetry.SlotHolder{{Slot: 1, Label: "unfret-mac-worker"}}, nil, 4 + perSlot, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			h := idleHost("linux-1", "linux", 1, 1)
			h.Report.CPUUsedPercent = ptr(tc.observedCores / 24 * 100)
			h.Report.HeavySlotHolders, h.Report.HeavySlots = tc.holders, tc.legacySlots
			h.Allocations = tc.allocations
			if got := effectiveCPU(h); !near(got, tc.wantUsed) {
				t.Errorf("effective cpu = %v, want %v", got, tc.wantUsed)
			}
			if l, u := HeavyHolders(h.Report, h.Allocations); l != tc.wantLeased || u != tc.wantUnleased {
				t.Errorf("holders = %d leased %d unleased, want %d and %d", l, u, tc.wantLeased, tc.wantUnleased)
			}
		})
	}
}

func TestBenchmarkWeightingGolden(t *testing.T) {
	hosts := []Host{
		idleHost("mini", "darwin", 4259, 29185),
		idleHost("studio", "darwin", 2720, 21800),
		idleHost("bee", "linux", 2652, 15182),
	}
	for os, want := range map[string]map[string]float64{
		"any":    {"mini": 1114894.2326516898, "studio": 770038.9600533209, "bee": 634528.6754749544},
		"darwin": {"mini": 835325.7325374311, "studio": 563546.245038514, "bee": 0},
	} {
		d := Pick(ResourceVector{WorkloadKind: "delegate", OS: os}, hosts)
		for _, c := range d.Candidates {
			if !near(c.Score, want[c.Host]) {
				t.Errorf("%s on %s score = %v, want %v", os, c.Host, c.Score, want[c.Host])
			}
		}
	}
}

func TestTierOrdering(t *testing.T) {
	linux, mac, laptop := idleHost("bee", "linux", 2652, 15182), idleHost("mini", "darwin", 4259, 29185), idleHost("laptop", "darwin", 9000, 90000)
	studio := idleHost("studio", "darwin", 2720, 21800)
	laptop.Config.AlwaysOn = false
	busyLinux := linux
	busyLinux.Drained = true
	drainedMac := mac
	drainedMac.Drained = true
	heldLinux := linux
	heldLinux.Held = true
	smallMem := idleHost("bee", "linux", 2652, 15182)
	smallMem.Report.MemTotalGB, smallMem.Report.MemAvailGB = ptr(62.7), ptr(60.0)
	pendingMem := idleHost("a", "linux", 2652, 15182)
	pendingMem.Report.MemAvailGB = ptr(32.0)
	pendingMem.Allocations = []Allocation{{MemGB: 16, PendingSample: true}}
	lessMem := idleHost("b", "linux", 2652, 15182)
	lessMem.Report.MemAvailGB = ptr(24.0)
	missing := func(inGrace bool) Host {
		h := idleHost("bee", "linux", 2652, 15182)
		h.Freshness, h.Report, h.InStartupGrace = telemetry.FreshnessMissing, nil, inGrace
		return h
	}
	for name, tc := range map[string]struct {
		req     ResourceVector
		hosts   []Host
		host    string
		outcome Outcome
	}{
		"linux first despite a lower score": {ResourceVector{}, []Host{mac, linux}, "bee", OutcomePlaced},
		"any prefers linux":                 {ResourceVector{OS: "any"}, []Host{mac, linux}, "bee", OutcomePlaced},
		"spill to an always-on mac at once": {ResourceVector{}, []Host{mac, busyLinux}, "mini", OutcomePlaced},
		"linux only":                        {ResourceVector{OS: "linux"}, []Host{mac, busyLinux}, "", OutcomeQueued},
		"darwin only":                       {ResourceVector{OS: "darwin"}, []Host{drainedMac, linux}, "", OutcomeQueued},
		"preferred Mac excluded":            {ResourceVector{OS: "darwin", ExcludeHosts: []string{"mini"}}, []Host{mac, studio, linux}, "studio", OutcomePlaced},
		"all Macs excluded":                 {ResourceVector{OS: "darwin", ExcludeHosts: []string{"mini", "studio"}}, []Host{mac, studio, linux}, "", OutcomeRejected},
		"mac-only slot":                     {ResourceVector{SlotKind: "ci-darwin"}, []Host{mac, linux}, "mini", OutcomePlaced},
		"laptop excluded":                   {ResourceVector{}, []Host{laptop, drainedMac}, "", OutcomeQueued},
		"laptop only after always-on":       {ResourceVector{AllowLaptop: true}, []Host{laptop, mac}, "mini", OutcomePlaced},
		"laptop when allowed":               {ResourceVector{AllowLaptop: true}, []Host{laptop, drainedMac}, "laptop", OutcomePlaced},
		"retained laptop":                   {ResourceVector{RetainedHost: "laptop"}, []Host{laptop, mac}, "laptop", OutcomePlaced},
		"cloud overflow":                    {ResourceVector{Overflow: OverflowCloud}, []Host{busyLinux, mac}, "", OutcomeOverflowCloud},
		"cloud overflow prefers local":      {ResourceVector{OS: "any", Overflow: OverflowCloud}, []Host{linux, mac}, "bee", OutcomePlaced},
		"darwin before cloud":               {ResourceVector{OS: "darwin", Overflow: OverflowCloud}, []Host{linux, mac}, "mini", OutcomePlaced},
		"impossible everywhere":             {ResourceVector{CPUCores: 25}, []Host{linux, mac}, "", OutcomeRejected},
		"unmounted volume everywhere":       {ResourceVector{RequiredVolume: "/nope"}, []Host{linux, mac}, "", OutcomeQueued},
		"memory above the reported total":   {ResourceVector{MemGB: 64}, []Host{smallMem}, "", OutcomeQueued},
		"memory above the configured total": {ResourceVector{MemGB: 65}, []Host{smallMem}, "", OutcomeRejected},
		"memory granted since the report":   {ResourceVector{}, []Host{pendingMem, lessMem}, "b", OutcomePlaced},
		"retained missing in grace":         {ResourceVector{RetainedHost: "bee"}, []Host{missing(true)}, "", OutcomeQueued},
		"retained missing after grace":      {ResourceVector{RetainedHost: "bee"}, []Host{missing(false)}, "", OutcomeRetainedHostUnreachable},
		"retained impossible in grace":      {ResourceVector{RetainedHost: "bee", CPUCores: 25}, []Host{missing(true)}, "", OutcomeRetainedHostUnreachable},
		"overflow missing in grace":         {ResourceVector{Overflow: OverflowCloud}, []Host{drainedMac, missing(true)}, "", OutcomeQueued},
		"overflow missing after grace":      {ResourceVector{Overflow: OverflowCloud}, []Host{drainedMac, missing(false)}, "", OutcomeOverflowCloud},
		"overflow impossible in grace":      {ResourceVector{Overflow: OverflowCloud, CPUCores: 25}, []Host{missing(true)}, "", OutcomeOverflowCloud},
		"reported host placed in grace":     {ResourceVector{}, []Host{mac, missing(true)}, "mini", OutcomePlaced},
		"retained host held":                {ResourceVector{RetainedHost: "bee", Overflow: OverflowCloud}, []Host{heldLinux}, "", OutcomeQueued},
	} {
		if d := Pick(tc.req, tc.hosts); d.Host != tc.host || d.Outcome != tc.outcome {
			t.Errorf("%s: got %s %q (%s), want %s %q", name, d.Outcome, d.Host, d.Reason, tc.outcome, tc.host)
		}
	}
}

func TestAdmissionFiltersAndRetainedHost(t *testing.T) {
	const slotCap = true
	t3 := ResourceVector{T3: &T3Requirements{ControllerHost: "studio2", ControllerEnvironmentID: "ctrl", Repo: "org/repo",
		Requirements: []ModelRequirement{{DriverKind: "codex", Model: "model"}}}}
	macCI := ResourceVector{OS: "darwin", SlotKind: "ci-macos", RequiredCapabilities: []string{"fleetinator-ci"}, RequiredVolume: "/Volumes/CI", NeedsSimulator: true}
	macSlot := func(requester string) func(*Host) {
		return func(h *Host) {
			h.Config.CISlots["ci-macos"] = 2
			h.Report.CISupervised = true
			h.Report.Simlock = &telemetry.SimlockStatus{Running: 1, MaxRunning: 2, Requesters: []string{requester}}
			h.Allocations = []Allocation{{SlotKind: "ci-macos", SlotIndex: 1, NeedsSimulator: true}}
		}
	}
	sim := func(running, reserved int) *telemetry.SimlockStatus {
		return &telemetry.SimlockStatus{Running: running, Reserved: reserved, MaxRunning: 10}
	}
	taken := func(kind string, n int) (out []Allocation) {
		for i := range n {
			out = append(out, Allocation{SlotKind: kind, SlotIndex: i + 1})
		}
		return out
	}
	for name, tc := range map[string]struct {
		req     ResourceVector
		mutate  func(h *Host)
		reason  string
		slotCap bool
		queue   bool
	}{
		"healthy":          {},
		"excluded host":    {req: ResourceVector{ExcludeHosts: []string{"mac-1"}}, reason: "excluded by caller"},
		"missing T3":       {queue: true, req: t3, mutate: func(h *Host) { h.Report.T3 = nil }, reason: "T3 telemetry is missing"},
		"stale T3":         {queue: true, req: t3, mutate: func(h *Host) { h.Report.T3.SampledAt = h.Now.Add(-time.Minute) }, reason: "T3 telemetry is stale"},
		"stale controller": {queue: true, req: t3, mutate: func(h *Host) { h.ControllerFreshness = telemetry.FreshnessStale }, reason: "controller telemetry"},
		"controller in grace": {queue: true, req: t3, mutate: func(h *Host) {
			h.InStartupGrace, h.ControllerFreshness, h.ControllerT3 = true, telemetry.FreshnessMissing, nil
		}, reason: "controller telemetry"},
		"no T3 environment": {req: t3, mutate: func(h *Host) {
			h.Config.EnvironmentID, h.Freshness = "", telemetry.FreshnessStale
		}, reason: "no T3 environment"},
		"missing shhwitch":              {queue: true, req: t3, reason: "shhwitch unavailable"},
		"disconnected":                  {req: t3, mutate: func(h *Host) { h.Shhwitch = &telemetry.ShhwitchHostHealth{State: "disconnected"} }, reason: "shhwitch"},
		"stale":                         {queue: true, mutate: func(h *Host) { h.Freshness = telemetry.FreshnessStale }, reason: "telemetry is stale"},
		"silent":                        {mutate: func(h *Host) { h.Freshness = telemetry.FreshnessSilent }, reason: "telemetry is silent"},
		"missing":                       {mutate: func(h *Host) { h.Freshness, h.Report = telemetry.FreshnessMissing, nil }, reason: "telemetry is missing"},
		"drained":                       {queue: true, mutate: func(h *Host) { h.Drained = true }, reason: "drained"},
		"unknown work":                  {queue: true, mutate: func(h *Host) { h.Allocations = []Allocation{{Unknown: true}} }, reason: "unknown state"},
		"cpu just below 95":             {mutate: func(h *Host) { h.Report.CPUUsedPercent = ptr(94.9) }},
		"cpu at 95":                     {queue: true, mutate: func(h *Host) { h.Report.CPUUsedPercent = ptr(95.0) }, reason: "cpu 95.0%"},
		"projected cpu":                 {queue: true, req: ResourceVector{CPUCores: 21}, mutate: func(h *Host) { h.Allocations = []Allocation{{CPUCores: 4}} }, reason: "cpu full"},
		"memory ratio at floor":         {queue: true, mutate: func(h *Host) { h.Report.MemAvailRatio = ptr(0.05) }, reason: "memory available ratio"},
		"available memory":              {queue: true, req: ResourceVector{MemGB: 9}, mutate: func(h *Host) { h.Report.MemAvailGB = ptr(8.0) }, reason: "memory full"},
		"unreserved memory":             {queue: true, req: ResourceVector{MemGB: 9}, mutate: func(h *Host) { h.Allocations = []Allocation{{MemGB: 56}} }, reason: "memory full"},
		"disk at floor":                 {mutate: func(h *Host) { h.Report.Disks[1].FreeGB = 40 }},
		"any volume below floor":        {queue: true, mutate: func(h *Host) { h.Report.Disks[1].FreeGB = 39.9 }, reason: "/Volumes/CI has 39.9"},
		"required volume above floor":   {req: ResourceVector{RequiredVolume: "/home/me"}, mutate: func(h *Host) { h.Report.Disks[1].FreeGB = 1 }},
		"required volume below floor":   {queue: true, req: ResourceVector{RequiredVolume: "/Volumes/CI"}, mutate: func(h *Host) { h.Report.Disks[1].FreeGB = 1 }, reason: "/Volumes/CI has 1.0"},
		"requested disk above floor":    {req: ResourceVector{DiskGB: 60}},
		"requested disk below floor":    {queue: true, req: ResourceVector{DiskGB: 61}, reason: "/home/me has 100.0"},
		"requested disk on its volume":  {req: ResourceVector{DiskGB: 60, RequiredVolume: "/home/me"}, mutate: func(h *Host) { h.Report.Disks[1].FreeGB = 50 }},
		"disk granted since the report": {queue: true, req: ResourceVector{DiskGB: 12}, mutate: func(h *Host) { h.Allocations = []Allocation{{DiskGB: 49, PendingSample: true}} }, reason: "/home/me has 100.0"},
		"disk shown in the report":      {req: ResourceVector{DiskGB: 12}, mutate: func(h *Host) { h.Allocations = []Allocation{{DiskGB: 49}} }},
		"disk granted on another volume": {req: ResourceVector{DiskGB: 12, RequiredVolume: "/home/me"}, mutate: func(h *Host) {
			h.Allocations = []Allocation{{DiskGB: 49, Volume: "/Volumes/CI", PendingSample: true}}
		}},
		"configured disk floor":          {queue: true, mutate: func(h *Host) { h.Config.HeavyRunMinFreeGB = ptr(101) }, reason: "below the 101 GiB floor"},
		"configured disk floor below 40": {queue: true, mutate: func(h *Host) { h.Config.HeavyRunMinFreeGB = ptr(10); h.Report.Disks[1].FreeGB = 39.9 }, reason: "below the 40 GiB floor"},
		"severe pressure":                {queue: true, mutate: func(h *Host) { h.Report.Pressure = &telemetry.PressureSnapshot{Level: telemetry.PressureSevere} }, reason: "severe OS pressure"},
		"elevated pressure":              {mutate: func(h *Host) { h.Report.Pressure = &telemetry.PressureSnapshot{Level: telemetry.PressureElevated} }},
		"missing capability":             {req: ResourceVector{RequiredCapabilities: []string{"runsc"}}, reason: `missing capability "runsc"`},
		"containers capability":          {req: ResourceVector{RequiredCapabilities: []string{"containers", "darwin"}}, mutate: func(h *Host) { h.Config.Containers = true }},
		"sim user matches":               {req: ResourceVector{SimUser: "unfret"}, mutate: func(h *Host) { h.Config.SimUser = "unfret" }},
		"sim user differs":               {req: ResourceVector{SimUser: "unfret"}, mutate: func(h *Host) { h.Config.SimUser = "ericlitman" }, reason: "simUser"},
		"sim user unset on host":         {req: ResourceVector{SimUser: "unfret"}, reason: "simUser"},
		"mac CI simulator counted once":  {req: macCI, mutate: macSlot("ci-mac-1-slot-1")},
		"external simulator plus mac CI": {req: macCI, mutate: macSlot("external"), reason: "simulators full"},
		"simulators free":                {req: ResourceVector{NeedsSimulator: true}, mutate: func(h *Host) { h.Report.Simlock = sim(5, 4) }},
		"simulators reserved":            {req: ResourceVector{NeedsSimulator: true}, mutate: func(h *Host) { h.Report.Simlock = sim(5, 5) }, reason: "simulators full"},
		"leased simulators not yet running": {req: ResourceVector{NeedsSimulator: true}, mutate: func(h *Host) {
			h.Report.Simlock = &telemetry.SimlockStatus{MaxRunning: 2}
			h.Allocations = []Allocation{{NeedsSimulator: true}, {NeedsSimulator: true}}
		}, reason: "simulators full"},
		"simulators granted since the report": {req: ResourceVector{NeedsSimulator: true}, mutate: func(h *Host) {
			h.Report.Simlock = &telemetry.SimlockStatus{Running: 1, MaxRunning: 2}
			h.Allocations = []Allocation{{NeedsSimulator: true, PendingSample: true}}
		}, reason: "simulators full"},
		"simlock missing":               {req: ResourceVector{NeedsSimulator: true}, reason: "simlock telemetry missing"},
		"simlock error":                 {req: ResourceVector{NeedsSimulator: true}, mutate: func(h *Host) { h.Report.SimlockError = "exit 1" }, reason: "simlock error: exit 1"},
		"simlock error without request": {mutate: func(h *Host) { h.Report.SimlockError = "exit 1" }},
		"slot kind not configured":      {req: ResourceVector{SlotKind: "ci-linux"}, reason: "no ci-linux slots configured", slotCap: slotCap},
		"boot ID missing":               {req: ResourceVector{SlotKind: "ci-darwin"}, mutate: func(h *Host) { h.Report.BootID = "" }, reason: "boot ID"},
		"capacity units":                {mutate: func(h *Host) { h.Allocations = taken("other", 4) }, reason: "capacity units", slotCap: slotCap},
		"heavy-run slots":               {mutate: func(h *Host) { h.Config.HeavyRunSlots = 1; h.Report.HeavySlots = []int{1} }, reason: "heavy-run-turn slots", slotCap: slotCap},
		"ci slots":                      {req: ResourceVector{SlotKind: "ci-darwin"}, mutate: func(h *Host) { h.Allocations = taken("ci-darwin", 2) }, reason: "ci-darwin slots taken", slotCap: slotCap},
		"ci slots lowered below a live index": {req: ResourceVector{SlotKind: "ci-darwin"}, mutate: func(h *Host) {
			h.Config.CISlots = map[string]int{"ci-darwin": 1}
			h.Allocations = []Allocation{{SlotKind: "ci-darwin", SlotIndex: 2}}
		}, reason: "all 1 ci-darwin slots taken", slotCap: slotCap},
		"heavy-run slot held by a ci worker": {mutate: func(h *Host) {
			h.Config.HeavyRunSlots = 2
			h.Allocations = []Allocation{{LeaseID: "ci", SlotKind: "ci-darwin", SlotIndex: 1}, {LeaseID: "new"}}
			h.Report.HeavySlotHolders = []telemetry.SlotHolder{{Slot: 1, LeaseID: "ci"}}
		}, reason: "heavy-run-turn slots", slotCap: slotCap},
		"Mac review needs a heavy slot": {req: ResourceVector{SlotKind: "unfret-mac"}, mutate: func(h *Host) {
			h.Config.CISlots["unfret-mac"] = 1
			h.Config.HeavyRunSlots = 1
			h.Report.HeavySlots = []int{1}
		}, reason: "heavy-run-turn slots", slotCap: slotCap},
	} {
		t.Run(name, func(t *testing.T) {
			h, other := idleHost("mac-1", "darwin", 2000, 20000), idleHost("mac-2", "darwin", 4000, 40000)
			if tc.req.T3 != nil {
				h.Now = time.Unix(1800000000, 0)
				h.Config.EnvironmentID = "env"
				h.Config.Accounts = map[string][]string{"codex": {"direct"}}
				h.Report.T3 = &telemetry.T3Report{SampledAt: h.Now, EnvironmentID: "env", Projects: []telemetry.T3Project{{CanonicalKey: "github.com/org/repo", WorkspaceRoot: "/repo"}}}
				h.Report.SampledAt, h.ControllerSampledAt = h.Now, h.Now
				h.ControllerFreshness = telemetry.FreshnessFresh
				h.ControllerT3 = &telemetry.T3Report{SampledAt: h.Now, EnvironmentID: "ctrl", Links: []telemetry.T3Link{{EnvironmentID: "env", Access: "full-access", ExpiresAt: h.Now.Add(time.Hour)}}}
			}
			if tc.mutate != nil {
				tc.mutate(&h)
			}
			d := Pick(tc.req, []Host{h})
			if (d.Outcome == OutcomePlaced) != (tc.reason == "") || !strings.Contains(d.Reason, tc.reason) {
				t.Errorf("got %s (%s), want reason %q", d.Outcome, d.Reason, tc.reason)
			}

			retained := tc.req
			retained.RetainedHost, retained.Overflow = "mac-1", OverflowCloud
			d = Pick(retained, []Host{other, h})
			if tc.reason == "" || tc.slotCap {
				if d.Outcome != OutcomePlaced || d.Host != "mac-1" {
					t.Errorf("retained: got %s %q (%s), want mac-1", d.Outcome, d.Host, d.Reason)
				}
				for _, a := range h.Allocations {
					if tc.req.SlotKind != "" && a.SlotIndex == d.SlotIndex {
						t.Errorf("retained: slot %d is already taken", d.SlotIndex)
					}
				}
			} else {
				want := OutcomeRetainedHostUnreachable
				if tc.queue {
					want = OutcomeQueued
				}
				if d.Outcome != want || d.Host != "" || !strings.Contains(d.Reason, tc.reason) {
					t.Errorf("retained: got %s %q (%s), want %s for %q", d.Outcome, d.Host, d.Reason, want, tc.reason)
				}
			}
		})
	}
	for name, tc := range map[string]struct {
		allocations []Allocation
		holders     []telemetry.SlotHolder
		legacySlots []int
		want        int
	}{
		"one lease holding two slots does not hide an unstarted lease": {
			[]Allocation{{LeaseID: "a"}, {LeaseID: "b"}},
			[]telemetry.SlotHolder{{Slot: 1, LeaseID: "a", CWD: "/w"}, {Slot: 2, LeaseID: "a", CWD: "/w"}}, nil, 3},
		"a ci holder does not hide a workerless lease": {
			[]Allocation{{LeaseID: "ci", SlotKind: "ci-linux"}, {LeaseID: "a"}},
			[]telemetry.SlotHolder{{Slot: 1, LeaseID: "ci", CWD: "/w"}}, nil, 2},
		"an unidentified holder does not hide a new lease": {
			[]Allocation{{LeaseID: "a"}}, []telemetry.SlotHolder{{Slot: 1, CWD: "/w"}}, nil, 2},
		"slots without a holder count once": {
			[]Allocation{{LeaseID: "a"}}, []telemetry.SlotHolder{{Slot: 1, LeaseID: "a"}}, []int{1, 2}, 2},
		"Mac review reserves a heavy slot before ready": {
			[]Allocation{{SlotKind: "unfret-mac"}}, nil, nil, 1},
		"Mac review holds its reserved heavy slot": {
			[]Allocation{{SlotKind: "unfret-mac"}}, []telemetry.SlotHolder{{Slot: 1, Label: "unfret-mac-worker"}}, []int{1}, 1},
	} {
		h := idleHost("linux-1", "linux", 1, 1)
		h.Allocations, h.Report.HeavySlotHolders, h.Report.HeavySlots = tc.allocations, tc.holders, tc.legacySlots
		for limit, want := range map[int]Outcome{tc.want: OutcomeQueued, tc.want + 1: OutcomePlaced} {
			h.Config.HeavyRunSlots = limit
			if d := Pick(ResourceVector{}, []Host{h}); d.Outcome != want {
				t.Errorf("%s: with %d heavy-run slots got %s (%s), want %s", name, limit, d.Outcome, d.Reason, want)
			}
		}
	}
	if d := Pick(ResourceVector{RetainedHost: "gone"}, []Host{idleHost("mac-1", "darwin", 1, 1)}); d.Outcome != OutcomeRetainedHostUnreachable {
		t.Errorf("unregistered retained host: got %s", d.Outcome)
	}
}

func TestAttributeWorkflowHolders(t *testing.T) {
	lease := WorkflowLease{Host: "host", EnvironmentID: "controller", LeaseID: "assigned", DeliveryRunID: "delivery", ActiveRunIDs: []string{"child"}}
	for name, tc := range map[string]struct{ host, env, run, explicit, want string }{
		"delivery":          {"host", "controller", "delivery", "", "assigned"},
		"descendant":        {"host", "controller", "child", "", "assigned"},
		"other environment": {"host", "other", "child", "", ""},
		"other host":        {"other", "controller", "child", "", ""},
		"other run":         {"host", "controller", "other", "", ""},
		"explicit":          {"host", "controller", "child", "existing", "existing"},
	} {
		h := idleHost(tc.host, "linux", 1, 1)
		cached := []telemetry.SlotHolder{{Slot: 1, WorkflowEnvironmentID: tc.env, WorkflowRunID: tc.run, LeaseID: tc.explicit}}
		h.Report.HeavySlotHolders = cached
		h.Allocations = []Allocation{{LeaseID: lease.LeaseID}}
		AttributeWorkflowHolders(h.Report, []WorkflowLease{lease})
		if cached[0].LeaseID != tc.explicit || h.Report.HeavySlotHolders[0].LeaseID != tc.want {
			t.Errorf("%s: cached=%v, attributed=%v", name, cached, h.Report.HeavySlotHolders)
		}
		leased, unleased := HeavyHolders(h.Report, h.Allocations)
		if (leased == 1) != (tc.want == "assigned") || heavySlotsInUse(h) != 1+unleased {
			t.Errorf("%s: leased=%d unleased=%d slots=%d", name, leased, unleased, heavySlotsInUse(h))
		}
	}
}

func TestServing(t *testing.T) {
	req := ResourceVector{SlotKind: UnfretMacSlot, OS: "darwin", NeedsSimulator: true, CPUCores: 4, MemGB: 8}
	for _, tc := range []struct {
		name   string
		change func(*Host)
		want   bool
	}{
		{"busy", func(h *Host) {
			h.Report.CPUUsedPercent = ptr(99.0)
			h.Report.MemAvailRatio = ptr(0.01)
			h.Report.Simlock.Running = 1
			h.Allocations = []Allocation{{SlotKind: UnfretMacSlot, SlotIndex: 1}}
			h.Held = true
		}, true},
		{"impossible", func(h *Host) { h.Config.TotalCPUCores = 2 }, false},
		{"missing slot", func(h *Host) { h.Config.CISlots = nil }, false},
		{"missing simulator", func(h *Host) { h.Report.Simlock = nil }, false},
		{"zero simulator capacity", func(h *Host) { h.Report.Simlock.MaxRunning = 0 }, false},
		{"missing CPU and memory telemetry", func(h *Host) {
			h.Report.CPUUsedPercent = nil
			h.Report.MemAvailRatio = nil
		}, false},
		{"probe failed", func(h *Host) { h.Report.HeavySlotError = "failed" }, false},
		{"unknown", func(h *Host) { h.Allocations = []Allocation{{Unknown: true}} }, false},
		{"drained", func(h *Host) { h.Drained = true }, false},
		{"disk floor", func(h *Host) { h.Config.HeavyRunMinFreeGB = ptr(101) }, false},
		{"pending volume", func(h *Host) { h.Allocations = []Allocation{{PendingSample: true, DiskGB: 61}} }, false},
		{"laptop", func(h *Host) { h.Config.AlwaysOn = false }, false},
	} {
		h := idleHost("mac", "darwin", 1, 1)
		h.Config.CISlots[UnfretMacSlot] = 1
		h.Report.Simlock = &telemetry.SimlockStatus{MaxRunning: 1}
		tc.change(&h)
		if got := Serving(req, h); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}
