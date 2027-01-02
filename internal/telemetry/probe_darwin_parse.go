package telemetry

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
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

func parseDarwinPressure(out string) *PressureSnapshot {
	level, err := strconv.Atoi(out)
	if err != nil {
		return &PressureSnapshot{Error: "kern.memorystatus_vm_pressure_level is unreadable"}
	}
	snap := &PressureSnapshot{DarwinVMLevel: level}
	switch level {
	case 1:
		snap.Level = PressureNormal
	case 2:
		snap.Level = PressureElevated
	case 4:
		snap.Level = PressureSevere
	default:
		snap.Error = fmt.Sprintf("unknown kern.memorystatus_vm_pressure_level %d", level)
	}
	return snap
}

func parseSimlockStatus(raw []byte) (*SimlockStatus, error) {
	var payload struct {
		Leases []struct {
			RequesterID string `json:"requesterId"`
		} `json:"leases"`
		Capacity struct {
			IOS *struct {
				Running    *int `json:"running"`
				Reserved   *int `json:"reserved"`
				MaxRunning *int `json:"maxRunning"`
				Limit      *int `json:"limit"`
			} `json:"ios"`
		} `json:"capacity"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("decode simlock status: %w", err)
	}
	ios := payload.Capacity.IOS
	if ios == nil || ios.Running == nil || ios.Reserved == nil || ios.MaxRunning == nil || ios.Limit == nil {
		return nil, errors.New("simlock status has no complete capacity.ios")
	}
	status := &SimlockStatus{
		Running:    *ios.Running,
		Reserved:   *ios.Reserved,
		MaxRunning: *ios.MaxRunning,
		MaxDevices: *ios.Limit,
	}
	for _, l := range payload.Leases {
		if id := strings.TrimSpace(l.RequesterID); id != "" && !slices.Contains(status.Requesters, id) {
			status.Requesters = append(status.Requesters, id)
		}
	}
	return status, nil
}
