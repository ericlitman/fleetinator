package scorer

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const (
	OverflowCloud   = "cloud"
	UnfretMacSlot   = "unfret-mac"
	UnfretMacWorker = "unfret-mac-worker"

	maxCPUPercent      = 95
	minMemAvailRatio   = 0.05
	defaultDiskFloorGB = 40
)

type ResourceVector struct {
	T3                   *T3Requirements `json:"t3,omitempty"`
	WorkloadKind         string          `json:"workloadKind"`
	CPUCores             float64         `json:"cpuCores"`
	MemGB                float64         `json:"memGb"`
	DiskGB               int             `json:"diskGb,omitempty"`
	SlotKind             string          `json:"slotKind,omitempty"`
	SimUser              string          `json:"simUser,omitempty"`
	NeedsSimulator       bool            `json:"needsSimulator,omitempty"`
	RequiredCapabilities []string        `json:"requiredCapabilities,omitempty"`
	ExcludeHosts         []string        `json:"excludeHosts,omitempty"`
	RequiredVolume       string          `json:"requiredVolume,omitempty"`
	OS                   string          `json:"os,omitempty"`
	AllowLaptop          bool            `json:"allowLaptop,omitempty"`
	Overflow             string          `json:"overflow,omitempty"`
	RetainedHost         string          `json:"retainedHost,omitempty"`
}

func (r ResourceVector) Validate() error {
	if r.WorkloadKind == "" {
		return errors.New("workloadKind is required")
	}
	for name, v := range map[string]float64{"cpuCores": r.CPUCores, "memGb": r.MemGB, "diskGb": float64(r.DiskGB)} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("%s must be a finite number >= 0", name)
		}
	}
	if r.Overflow != "" && r.Overflow != OverflowCloud {
		return fmt.Errorf("overflow must be empty or %q", OverflowCloud)
	}
	switch r.OS {
	case "", "any", "linux", "darwin":
		return nil
	default:
		return errors.New("os must be any, linux or darwin")
	}
}

type Allocation struct {
	LeaseID        string
	SlotKind       string
	SlotIndex      int
	CPUCores       float64
	MemGB          float64
	DiskGB         int
	Volume         string
	NeedsSimulator bool
	Unknown        bool
	GrantedAt      time.Time
	// PendingSample marks an allocation granted no earlier than the server received the host's report, so the report does not show its use.
	PendingSample bool
	// Offered marks an unlaunched CI offer.
	Offered bool
}

// Yields reports whether idle CI offers give way to the request: it cannot wait for capacity.
func (r ResourceVector) Yields() bool { return r.Overflow == OverflowCloud || r.RetainedHost != "" }

type Host struct {
	Shhwitch            *telemetry.ShhwitchHostHealth
	ControllerT3        *telemetry.T3Report
	ControllerFreshness telemetry.Freshness
	ControllerSampledAt time.Time
	ControllerHost      string
	Now                 time.Time
	Config              registry.HostConfig
	Freshness           telemetry.Freshness
	InStartupGrace      bool
	Report              *telemetry.HostReport
	ReceivedAt          time.Time
	Drained             bool
	Held                bool
	Allocations         []Allocation
}

type Outcome string

const (
	OutcomePlaced                  Outcome = "placed"
	OutcomeQueued                  Outcome = "queued"
	OutcomeOverflowCloud           Outcome = "overflow_cloud"
	OutcomeRejected                Outcome = "rejected"
	OutcomeRetainedHostUnreachable Outcome = "retained_host_unreachable"
)

// CandidateStatus tells why a host was or was not selectable.
type CandidateStatus string

const (
	StatusEligible CandidateStatus = "eligible"
	// StatusImpossible marks a host that can never run the request as configured.
	StatusImpossible CandidateStatus = "impossible"
	// StatusUnavailable marks a host excluded by its health or by a slot of its own kind.
	StatusUnavailable CandidateStatus = "unavailable"
	// StatusFull marks a healthy host whose shared CPU, memory or capacity units do not fit the request.
	StatusFull CandidateStatus = "full"
	// StatusHeld marks a host whose capacity an earlier queued request is waiting for.
	StatusHeld CandidateStatus = "held"
)

type Candidate struct {
	t3Target      *T3LaunchTarget
	queueRetained bool
	Host          string          `json:"host"`
	Status        CandidateStatus `json:"status"`
	Reason        string          `json:"reason,omitempty"`
	Tier          int             `json:"tier,omitempty"`
	Headroom      float64         `json:"headroom,omitempty"`
	Score         float64         `json:"score,omitempty"`
	SlotIndex     int             `json:"slotIndex,omitempty"`
}

type Decision struct {
	Outcome    Outcome         `json:"outcome"`
	Host       string          `json:"host,omitempty"`
	T3Target   *T3LaunchTarget `json:"t3Target,omitempty"`
	SlotIndex  int             `json:"slotIndex,omitempty"`
	Score      float64         `json:"score"`
	Reason     string          `json:"reason,omitempty"`
	Candidates []Candidate     `json:"candidates"`
}

func Pick(req ResourceVector, hosts []Host) Decision {
	if req.RetainedHost != "" {
		i := slices.IndexFunc(hosts, func(h Host) bool { return h.Config.Host == req.RetainedHost })
		if i < 0 {
			return Decision{
				Outcome:    OutcomeRetainedHostUnreachable,
				Reason:     fmt.Sprintf("%s: not in the hosts registry", req.RetainedHost),
				Candidates: []Candidate{},
			}
		}
		hosts = hosts[i : i+1]
	}

	d := Decision{Candidates: make([]Candidate, 0, len(hosts))}
	impossible, awaitingFirstReport := 0, false
	for _, h := range hosts {
		c := evaluate(req, h)
		switch c.Status {
		case StatusEligible:
			c.Headroom = headroom(h)
			c.Score = float64(h.Config.Weight) * benchmark(h.Config, req.OS) * c.Headroom
		case StatusImpossible:
			impossible++
		case StatusUnavailable:
			awaitingFirstReport = awaitingFirstReport || h.InStartupGrace && h.Freshness == telemetry.FreshnessMissing
		}
		d.Candidates = append(d.Candidates, c)
	}
	slices.SortStableFunc(d.Candidates, func(a, b Candidate) int {
		return cmp.Or(
			cmp.Compare(eligibleFirst(a), eligibleFirst(b)),
			cmp.Compare(a.Tier, b.Tier),
			cmp.Compare(b.Score, a.Score),
			cmp.Compare(a.Host, b.Host),
		)
	})

	switch {
	case len(d.Candidates) > 0 && d.Candidates[0].Status == StatusEligible:
		best := d.Candidates[0]
		d.Outcome, d.Host, d.SlotIndex, d.Score = OutcomePlaced, best.Host, best.SlotIndex, best.Score
		d.T3Target = best.t3Target
	case awaitingFirstReport, req.RetainedHost != "" && (d.Candidates[0].Status == StatusHeld || d.Candidates[0].Status == StatusFull || d.Candidates[0].queueRetained):
		d.Outcome, d.Reason = OutcomeQueued, reasons(d.Candidates)
	case req.RetainedHost != "":
		d.Outcome, d.Reason = OutcomeRetainedHostUnreachable, reasons(d.Candidates)
	case req.Overflow == OverflowCloud:
		d.Outcome, d.Reason = OutcomeOverflowCloud, reasons(d.Candidates)
	case impossible == len(hosts):
		d.Outcome, d.Reason = OutcomeRejected, reasons(d.Candidates)
	default:
		d.Outcome, d.Reason = OutcomeQueued, reasons(d.Candidates)
	}
	return d
}

func eligibleFirst(c Candidate) int {
	if c.Status == StatusEligible {
		return 0
	}
	return 1
}

func reasons(candidates []Candidate) string {
	parts := make([]string, len(candidates))
	for i, c := range candidates {
		parts[i] = c.Host + ": " + c.Reason
	}
	return strings.Join(parts, "; ")
}

func evaluate(req ResourceVector, h Host) Candidate {
	c := Candidate{Host: h.Config.Host}
	var ok bool
	if c.Tier, ok = tier(req, h.Config); !ok {
		c.Status, c.Reason = StatusImpossible, "host tier not allowed for this request"
		return c
	}
	if reason := impossibleReason(req, h); reason != "" {
		c.Status, c.Reason = StatusImpossible, reason
		return c
	}
	if reason := unhealthyReason(req, h); reason != "" {
		c.Status, c.Reason = StatusUnavailable, reason
		c.queueRetained = h.Freshness == telemetry.FreshnessStale
		return c
	}
	if reason := simulatorLoad(req, h); reason != "" {
		c.Status, c.Reason = StatusUnavailable, reason
		return c
	}
	if req.T3 != nil {
		var target T3LaunchTarget
		target, c.Status, c.Reason = ResolveT3Target(req, h)
		if c.Status != StatusEligible {
			c.queueRetained = c.Status == StatusUnavailable
			return c
		}
		c.t3Target = &target
	}
	if reason := loadReason(req, h); reason != "" {
		c.Status, c.Reason, c.queueRetained = StatusUnavailable, reason, true
		return c
	}
	slotIndex, reason := freeSlot(req, h)
	if reason != "" {
		c.Status, c.Reason = StatusUnavailable, reason
		return c
	}
	if reason := fullReason(req, h); reason != "" {
		c.Status, c.Reason = StatusFull, reason
		return c
	}
	if h.Held {
		c.Status, c.Reason = StatusHeld, "held for an earlier queued request"
		return c
	}
	c.Status, c.SlotIndex = StatusEligible, slotIndex
	return c
}

func tier(req ResourceVector, cfg registry.HostConfig) (int, bool) {
	macFallback := cfg.OS == "darwin" && req.OS != "darwin"
	switch {
	case req.RetainedHost != "":
		return 1, true
	case !cfg.AlwaysOn && !req.AllowLaptop, macFallback && req.Overflow == OverflowCloud:
		return 0, false
	case !cfg.AlwaysOn:
		return 3, true
	case macFallback:
		return 2, true
	default:
		return 1, true
	}
}

func impossibleReason(req ResourceVector, h Host) string {
	cfg := h.Config
	if slices.Contains(req.ExcludeHosts, cfg.Host) {
		return "excluded by caller"
	}
	if cfg.Weight <= 0 {
		return "weight is 0"
	}
	if req.T3 != nil {
		if reason := t3ImpossibleReason(*req.T3, h); reason != "" {
			return reason
		}
	}
	for _, capability := range req.RequiredCapabilities {
		if !hasCapability(cfg, capability) {
			return fmt.Sprintf("missing capability %q", capability)
		}
	}
	switch {
	case req.OS != "" && req.OS != "any" && req.OS != cfg.OS:
		return fmt.Sprintf("os is %q, request requires %q", cfg.OS, req.OS)
	case req.SimUser != "" && (cfg.OS != "darwin" || cfg.SimUser != req.SimUser):
		return fmt.Sprintf("simUser is %q, request requires %q", cfg.SimUser, req.SimUser)
	case req.NeedsSimulator && cfg.OS != "darwin":
		return "simulators require macOS"
	case req.RetainedHost == "" && req.SlotKind != "" && cfg.CISlots[req.SlotKind] == 0:
		return fmt.Sprintf("no %s slots configured", req.SlotKind)
	case req.CPUCores > float64(cfg.TotalCPUCores):
		return fmt.Sprintf("request needs %g cores, host has %d", req.CPUCores, cfg.TotalCPUCores)
	case req.MemGB > float64(cfg.TotalMemGB):
		return fmt.Sprintf("request needs %g GB memory, host has %d", req.MemGB, cfg.TotalMemGB)
	}
	return ""
}

func hasCapability(cfg registry.HostConfig, capability string) bool {
	return capability == cfg.OS || capability == "fleetinator-ci" && (cfg.OS == "linux" || cfg.OS == "darwin") ||
		capability == "containers" && cfg.Containers ||
		slices.Contains(cfg.Capabilities, capability)
}

func isVolume(name string) func(telemetry.DiskVolume) bool {
	return func(d telemetry.DiskVolume) bool { return d.Path == name }
}

func unhealthyReason(req ResourceVector, h Host) string {
	if h.Freshness != telemetry.FreshnessFresh || h.Report == nil {
		return fmt.Sprintf("telemetry is %s", h.Freshness)
	}
	rep := h.Report
	switch {
	case slices.Contains(req.RequiredCapabilities, "runsc") && (!rep.RunscReady || rep.RunscError != ""):
		return "runsc is not ready"
	case slices.Contains(req.RequiredCapabilities, "fleetinator-ci") && !rep.CISupervised:
		return "CI supervision is disabled"
	case h.Config.OS == "linux" && rep.DockerError != "" && slices.Contains(req.RequiredCapabilities, "containers"):
		return "docker error: " + rep.DockerError
	case req.SlotKind != "" && rep.BootID == "":
		return "boot ID telemetry missing"
	}
	if req.NeedsSimulator {
		switch {
		case rep.SimlockError != "":
			return "simlock error: " + rep.SimlockError
		case rep.Simlock == nil:
			return "simlock telemetry missing"
		case rep.Simlock.MaxRunning <= 0:
			return "simlock maxRunning is zero"
		}
	}
	if len(rep.Disks) == 0 {
		return "disk telemetry missing"
	}
	if req.RequiredVolume != "" && !slices.ContainsFunc(rep.Disks, isVolume(req.RequiredVolume)) {
		return fmt.Sprintf("volume %q not mounted", req.RequiredVolume)
	}
	return ""
}

func simulatorLoad(req ResourceVector, h Host) string {
	if req.NeedsSimulator {
		rep := h.Report
		leased := 0
		for _, a := range h.Allocations {
			if !a.NeedsSimulator {
				continue
			}
			if a.SlotKind == "ci-macos" && a.SlotIndex > 0 && slices.Contains(rep.Simlock.Requesters, fmt.Sprintf("ci-%s-slot-%d", h.Config.Host, a.SlotIndex)) {
				continue
			}
			leased++
		}
		if rep.Simlock.Running+rep.Simlock.Reserved+leased >= rep.Simlock.MaxRunning {
			return fmt.Sprintf("simulators full (%d running + %d reserved + %d leased of %d)", rep.Simlock.Running, rep.Simlock.Reserved, leased, rep.Simlock.MaxRunning)
		}
	}
	return ""
}

func Serving(req ResourceVector, h Host) bool {
	_, allowed := tier(req, h.Config)
	return allowed && impossibleReason(req, h) == "" && unhealthyReason(req, h) == "" &&
		availabilityReason(h) == "" && diskReason(req, h) == "" &&
		(!needsHeavySlot(req.SlotKind) || h.Report.HeavySlotError == "")
}

func availabilityReason(h Host) string {
	switch {
	case h.Drained:
		return "host is drained"
	case slices.ContainsFunc(h.Allocations, func(a Allocation) bool { return a.Unknown }):
		return "host has work in unknown state"
	case h.Report.CPUUsedPercent == nil:
		return "cpu telemetry missing"
	case h.Report.MemAvailRatio == nil || h.Report.MemAvailGB == nil:
		return "memory telemetry missing"
	}
	return ""
}

func loadReason(req ResourceVector, h Host) string {
	if reason := availabilityReason(h); reason != "" {
		return reason
	}
	rep := h.Report
	switch {
	case *rep.CPUUsedPercent >= maxCPUPercent:
		return fmt.Sprintf("cpu %.1f%% >= %d%%", *rep.CPUUsedPercent, maxCPUPercent)
	case *rep.MemAvailRatio <= minMemAvailRatio:
		return fmt.Sprintf("memory available ratio %.3f <= %.2f", *rep.MemAvailRatio, minMemAvailRatio)
	case rep.Pressure != nil && rep.Pressure.Level == telemetry.PressureSevere:
		return "severe OS pressure"
	}

	return diskReason(req, h)
}

func diskReason(req ResourceVector, h Host) string {
	floor := defaultDiskFloorGB
	if h.Config.HeavyRunMinFreeGB != nil && *h.Config.HeavyRunMinFreeGB > floor {
		floor = *h.Config.HeavyRunMinFreeGB
	}
	for _, d := range h.Report.Disks {
		if req.RequiredVolume != "" && d.Path != req.RequiredVolume {
			continue
		}
		claimed := req.DiskGB
		for _, a := range h.Allocations {
			if a.PendingSample && (a.Volume == "" || a.Volume == d.Path) {
				claimed += a.DiskGB
			}
		}
		if d.FreeGB-float64(claimed) < float64(floor) {
			return fmt.Sprintf("disk %s has %.1f GiB free, below the %d GiB floor plus %d GiB of new volumes", d.Path, d.FreeGB, floor, claimed)
		}
	}
	return ""
}

func fullReason(req ResourceVector, h Host) string {
	total := float64(h.Config.TotalCPUCores)
	switch used := effectiveCPU(h); {
	case used+req.CPUCores > total:
		return fmt.Sprintf("cpu full (%.1f of %.0f cores used, request needs %g)", used, total, req.CPUCores)
	case req.MemGB > freeMem(h):
		return fmt.Sprintf("memory full (%.1f GB free, request needs %g)", freeMem(h), req.MemGB)
	case req.RetainedHost == "" && len(h.Allocations) >= h.Config.CapacityUnits:
		return fmt.Sprintf("all %d capacity units taken", h.Config.CapacityUnits)
	}
	return ""
}

func needsHeavySlot(kind string) bool {
	return kind == "" || kind == UnfretMacSlot
}

func freeSlot(req ResourceVector, h Host) (int, string) {
	if req.RetainedHost == "" && needsHeavySlot(req.SlotKind) {
		if h.Report.HeavySlotError != "" {
			return 0, "heavy-run-turn probe error: " + h.Report.HeavySlotError
		}
		if heavySlotsInUse(h) >= h.Config.HeavyRunSlots {
			return 0, fmt.Sprintf("all %d heavy-run-turn slots held", h.Config.HeavyRunSlots)
		}
	}
	if req.SlotKind == "" {
		return 0, ""
	}
	taken := make(map[int]bool)
	for _, a := range h.Allocations {
		if a.SlotKind == req.SlotKind {
			taken[a.SlotIndex] = true
		}
	}
	if count := h.Config.CISlots[req.SlotKind]; len(taken) >= count && req.RetainedHost == "" {
		return 0, fmt.Sprintf("all %d %s slots taken", count, req.SlotKind)
	}
	index := 1
	for taken[index] {
		index++
	}
	return index, ""
}

func heavySlotsInUse(h Host) int {
	unmatched := slices.DeleteFunc(slices.Clone(h.Allocations), func(a Allocation) bool { return !needsHeavySlot(a.SlotKind) })
	slots := make(map[int]bool)
	for _, holder := range h.Report.HeavySlotHolders {
		slots[holder.Slot] = true
		unmatched = slices.DeleteFunc(unmatched, func(a Allocation) bool { return holds(holder, a) })
	}
	for _, slot := range h.Report.HeavySlots {
		slots[slot] = true
	}
	return len(slots) + len(unmatched)
}

// HeavyHolders counts the distinct heavy-run-turn slots held on a host, split by whether an allocation accounts for the holder.
func HeavyHolders(rep *telemetry.HostReport, allocations []Allocation) (leased, unleased int) {
	counted := make(map[int]bool)
	for _, holder := range rep.HeavySlotHolders {
		if counted[holder.Slot] {
			continue
		}
		counted[holder.Slot] = true
		if slices.ContainsFunc(allocations, func(a Allocation) bool { return holds(holder, a) }) {
			leased++
		} else {
			unleased++
		}
	}
	for _, slot := range rep.HeavySlots {
		if !counted[slot] {
			counted[slot] = true
			unleased++
		}
	}
	return leased, unleased
}

func holds(holder telemetry.SlotHolder, a Allocation) bool {
	if holder.Malformed {
		return false
	}
	if holder.LeaseID != "" {
		return holder.LeaseID == a.LeaseID
	}
	return !a.PendingSample && a.SlotKind == UnfretMacSlot && holder.Label == UnfretMacWorker
}

func effectiveCPU(h Host) float64 {
	total := float64(h.Config.TotalCPUCores)
	leasedCPU, reflectedCPU := 0.0, 0.0
	for _, a := range h.Allocations {
		leasedCPU += a.CPUCores
		if !a.PendingSample {
			reflectedCPU += a.CPUCores
		}
	}
	reserving := slices.DeleteFunc(slices.Clone(h.Allocations), func(a Allocation) bool { return a.CPUCores <= 0 })
	_, unleased := HeavyHolders(h.Report, reserving)
	unleasedCPU := float64(unleased) * total / float64(h.Config.HeavyRunSlots)
	externalCPU := max(0, *h.Report.CPUUsedPercent/100*total-reflectedCPU)
	return leasedCPU + max(externalCPU, unleasedCPU)
}

func freeMem(h Host) float64 {
	reserved := 0.0
	for _, a := range h.Allocations {
		reserved += a.MemGB
	}
	return max(0, min(float64(h.Config.TotalMemGB), *h.Report.MemAvailGB)-reserved)
}

func headroom(h Host) float64 {
	cpu, mem, units := float64(h.Config.TotalCPUCores), float64(h.Config.TotalMemGB), float64(h.Config.CapacityUnits)
	return max(0, min(
		(cpu-effectiveCPU(h))/cpu,
		freeMem(h)/mem,
		(units-float64(len(h.Allocations)))/units,
	))
}

func benchmark(cfg registry.HostConfig, os string) float64 {
	single, multi := float64(cfg.SingleCore), float64(cfg.MultiCore)
	if os == "darwin" {
		return math.Pow(single, 0.65) * math.Pow(multi, 0.35)
	}
	return math.Sqrt(single * multi)
}
