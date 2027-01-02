package sandbox

import (
	"regexp"

	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

// VolumeRoot holds the disk images of a host's sandboxes. Hosts report it as a disk volume.
const VolumeRoot = "/home/fleetinator-sandboxes"

var ID = regexp.MustCompile(`^rsv-[a-z0-9]+$`)
var Template = regexp.MustCompile(`^unfret-linux[@:][a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)

type Create struct {
	telemetry.SandboxReport
	Template string  `json:"template"`
	CPU      float64 `json:"cpu"`
	Memory   float64 `json:"memory"`
	DiskGB   int     `json:"diskGb"`
}

func Resources(cpu, memory float64, disk int) scorer.ResourceVector {
	return scorer.ResourceVector{WorkloadKind: "unfret-linux", SlotKind: "unfret-linux", OS: "linux",
		RequiredCapabilities: []string{"containers", "runsc"}, CPUCores: cpu, MemGB: memory, DiskGB: disk, RequiredVolume: VolumeRoot, Overflow: scorer.OverflowCloud}
}
