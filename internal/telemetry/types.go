package telemetry

import "time"

type DiskVolume struct {
	Path    string  `json:"path"`
	FreeGB  float64 `json:"freeGb"`
	TotalGB float64 `json:"totalGb"`
}

type WorkerIdentity struct {
	WorkerID  string `json:"workerId"`
	LeaseID   string `json:"leaseId"`
	Host      string `json:"host"`
	BootID    string `json:"bootId"`
	SlotIndex int    `json:"slotIndex"`
}

type WorkerReport struct {
	WorkerIdentity
	InvocationID string `json:"invocationId,omitempty"`
	State        string `json:"state"`
}

type SandboxReport struct {
	WorkerIdentity
	ID string `json:"id"`
}

type HostReport struct {
	T3               *T3Report         `json:"t3,omitempty"`
	RunscReady       bool              `json:"runscReady"`
	RunscError       string            `json:"runscError,omitempty"`
	Sandboxes        []SandboxReport   `json:"sandboxes,omitempty"`
	CISupervised     bool              `json:"ciSupervised,omitempty"`
	Workers          []WorkerReport    `json:"workers,omitempty"`
	DockerError      string            `json:"dockerError,omitempty"`
	Host             string            `json:"host"`
	OS               string            `json:"os"`
	Arch             string            `json:"arch"`
	BootID           string            `json:"bootId"`
	SampledAt        time.Time         `json:"sampledAt"`
	CPUCores         int               `json:"cpuCores"`
	CPUUsedPercent   *float64          `json:"cpuUsedPercent,omitempty"`
	Load1            float64           `json:"load1"`
	Load5            float64           `json:"load5"`
	Load15           float64           `json:"load15"`
	MemTotalGB       *float64          `json:"memTotalGb,omitempty"`
	MemAvailGB       *float64          `json:"memAvailGb,omitempty"`
	MemAvailRatio    *float64          `json:"memAvailRatio,omitempty"`
	Disks            []DiskVolume      `json:"disks"`
	HeavySlots       []int             `json:"heavySlots,omitempty"`
	HeavySlotHolders []SlotHolder      `json:"heavySlotHolders,omitempty"`
	HeavySlotError   string            `json:"heavySlotError,omitempty"`
	Pressure         *PressureSnapshot `json:"pressure,omitempty"`
	Simlock          *SimlockStatus    `json:"simlock,omitempty"`
	SimlockError     string            `json:"simlockError,omitempty"`
	ProbeErrors      map[string]string `json:"probeErrors,omitempty"`
}

type SlotHolder struct {
	ThreadID              string `json:"threadId,omitempty"`
	WorkflowEnvironmentID string `json:"workflowEnvironmentId,omitempty"`
	WorkflowRunID         string `json:"workflowRunId,omitempty"`
	Slot                  int    `json:"slot"`
	PID                   int    `json:"pid,omitempty"`
	Label                 string `json:"label,omitempty"`
	LeaseID               string `json:"leaseId,omitempty"`
	CWD                   string `json:"cwd,omitempty"`
	Legacy                bool   `json:"legacy,omitempty"`
	Malformed             bool   `json:"malformed,omitempty"`
}

type PressureLevel string

const (
	PressureNormal   PressureLevel = "normal"
	PressureElevated PressureLevel = "elevated"
	PressureSevere   PressureLevel = "severe"
)

type PressureReading struct {
	SomeAvg10 float64 `json:"someAvg10"`
	FullAvg10 float64 `json:"fullAvg10"`
}

type PressureSnapshot struct {
	Level         PressureLevel    `json:"level,omitempty"`
	CPU           *PressureReading `json:"cpu,omitempty"`
	Memory        *PressureReading `json:"memory,omitempty"`
	IO            *PressureReading `json:"io,omitempty"`
	DarwinVMLevel int              `json:"darwinVmLevel,omitempty"`
	Error         string           `json:"error,omitempty"`
}

type SimlockStatus struct {
	Requesters []string `json:"requesters,omitempty"`
	Running    int      `json:"running"`
	Reserved   int      `json:"reserved"`
	MaxRunning int      `json:"maxRunning"`
	MaxDevices int      `json:"maxDevices"`
}

type Freshness string

const (
	FreshnessFresh   Freshness = "fresh"
	FreshnessStale   Freshness = "stale"
	FreshnessSilent  Freshness = "silent"
	FreshnessMissing Freshness = "missing"
)

type CachedReport struct {
	Report     HostReport `json:"report"`
	ReceivedAt time.Time  `json:"receivedAt"`
}

type ProviderModelOption struct {
	ID     string `json:"id"`
	Values []any  `json:"values"`
}

type ProviderModel struct {
	ID      string                `json:"id"`
	Options []ProviderModelOption `json:"options"`
}

type ShhwitchPoolAccount struct {
	Enabled      bool            `json:"enabled,omitempty"`
	Installed    bool            `json:"installed,omitempty"`
	Status       string          `json:"status,omitempty"`
	Availability string          `json:"availability,omitempty"`
	AuthStatus   string          `json:"authStatus,omitempty"`
	Models       []ProviderModel `json:"models,omitempty"`
	InstanceID   string          `json:"instanceId"`
	Reason       string          `json:"reason,omitempty"`
	Metered      bool            `json:"metered,omitempty"`
}

type ShhwitchHostHealth struct {
	EnvironmentID string                           `json:"environmentId,omitempty"`
	State         string                           `json:"state"`
	LastFrameAt   time.Time                        `json:"lastFrameAt,omitzero"`
	Pools         map[string][]ShhwitchPoolAccount `json:"pools,omitempty"`
}

type ShhwitchSnapshot struct {
	Reachable bool                          `json:"reachable"`
	PolledAt  time.Time                     `json:"polledAt,omitzero"`
	Error     string                        `json:"error,omitempty"`
	Hosts     map[string]ShhwitchHostHealth `json:"hosts,omitempty"`
}
