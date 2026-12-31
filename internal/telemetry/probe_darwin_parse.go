package telemetry

import (
	"math"
	"strconv"
	"strings"
)

func parseDarwinIostatCPU(out string) (float64, bool) {
	idCol := -1
	samples := 0
	var lastIdle float64
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		if idCol < 0 {
			for i := 0; i+2 < len(fields); i++ {
				if fields[i] == "us" && fields[i+1] == "sy" && fields[i+2] == "id" {
					idCol = i + 2
					break
				}
			}
			continue
		}
		if len(fields) <= idCol {
			continue
		}
		idle, err := strconv.ParseFloat(fields[idCol], 64)
		if err != nil || math.IsNaN(idle) || math.IsInf(idle, 0) || idle < 0 || idle > 100 {
			continue
		}
		lastIdle = idle
		samples++
	}
	if samples < 2 {
		return 0, false
	}
	return 100.0 - lastIdle, true
}
