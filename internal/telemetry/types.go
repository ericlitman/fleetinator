package telemetry

import "time"

type PressureLevel string

const (
	PressureUnknown  PressureLevel = "unknown"
	PressureNormal   PressureLevel = "normal"
	PressureElevated PressureLevel = "elevated"
	PressureSevere   PressureLevel = "severe"
)

type Pressure struct {
	CPU    PressureLevel `json:"cpu"`
	Memory PressureLevel `json:"memory"`
	IO     PressureLevel `json:"io"`
	Disk   PressureLevel `json:"disk"`
}

type DiskVolume struct {
	Path    string  `json:"path"`
	FreeGB  float64 `json:"freeGb"`
	TotalGB float64 `json:"totalGb"`
}

type HeavySlotHolder struct {
	Slot         int    `json:"slot"`
	Label        string `json:"label,omitempty"`
	LeaseID      string `json:"leaseId,omitempty"`
	WorktreePath string `json:"worktreePath,omitempty"`
	PID          int    `json:"pid,omitempty"`
	Raw          string `json:"raw,omitempty"`
}

type SimlockStatus struct {
	Running    bool `json:"running"`
	Booted     int  `json:"booted"`
	Reserved   int  `json:"reserved"`
	MaxRunning int  `json:"maxRunning"`
	QueueDepth int  `json:"queueDepth"`
}

type ShmStatus struct {
	Present bool   `json:"present"`
	Owner   string `json:"owner,omitempty"`
	Mode    string `json:"mode,omitempty"`
}

type T3Status struct {
	Reachable     bool              `json:"reachable"`
	EnvironmentID string            `json:"environmentId,omitempty"`
	Projects      map[string]string `json:"projects,omitempty"`
}

type DockerStatus struct {
	Reachable bool     `json:"reachable"`
	Runtimes  []string `json:"runtimes,omitempty"`
	HasRunsc  bool     `json:"hasRunsc"`
}

type WorkerHeartbeat struct {
	WorkerID    string `json:"workerId"`
	SlotKind    string `json:"slotKind"`
	SlotIndex   int    `json:"slotIndex"`
	State       string `json:"state"`
	UnitName    string `json:"unitName,omitempty"`
	ContainerID string `json:"containerId,omitempty"`
}

type HostReport struct {
	Host             string            `json:"host"`
	OS               string            `json:"os"`
	Arch             string            `json:"arch"`
	BootID           string            `json:"bootId"`
	SampledAt        time.Time         `json:"sampledAt"`
	CPUCores         int               `json:"cpuCores"`
	CPUUsedPercent   float64           `json:"cpuUsedPercent"`
	Load1            float64           `json:"load1"`
	Load5            float64           `json:"load5"`
	Load15           float64           `json:"load15"`
	MemTotalGB       float64           `json:"memTotalGb"`
	MemAvailGB       float64           `json:"memAvailGb"`
	MemAvailRatio    float64           `json:"memAvailRatio"`
	Pressure         Pressure          `json:"pressure"`
	Disks            []DiskVolume      `json:"disks"`
	HeavySlotHolders []HeavySlotHolder `json:"heavySlotHolders"`
	Simlock          *SimlockStatus    `json:"simlock,omitempty"`
	Shm              *ShmStatus        `json:"shm,omitempty"`
	T3               T3Status          `json:"t3"`
	Docker           DockerStatus      `json:"docker"`
	Workers          []WorkerHeartbeat `json:"workers"`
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

type ShhwitchPoolAccount struct {
	InstanceID string `json:"instanceId"`
	Reason     string `json:"reason,omitempty"`
	Metered    bool   `json:"metered,omitempty"`
}

type ShhwitchHostHealth struct {
	State       string                           `json:"state"`
	LastFrameAt time.Time                        `json:"lastFrameAt,omitzero"`
	Pools       map[string][]ShhwitchPoolAccount `json:"pools,omitempty"`
}

type ShhwitchSnapshot struct {
	Reachable bool                          `json:"reachable"`
	PolledAt  time.Time                     `json:"polledAt,omitzero"`
	Error     string                        `json:"error,omitempty"`
	Hosts     map[string]ShhwitchHostHealth `json:"hosts,omitempty"`
}
