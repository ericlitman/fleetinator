package health

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ericlitman/fleetinator/internal/alerts"
	"github.com/ericlitman/fleetinator/internal/scaleset"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func (m *Monitor) Reaped(host, kind, id string) {
	m.mu.Lock()
	m.reaps = append(m.reaps, map[string]any{"host": host, "kind": kind, "id": id})
	m.mu.Unlock()
}

func (m *Monitor) capture(ctx context.Context, event string, props map[string]any) bool {
	err := alerts.Capture(ctx, "fleetinator_"+event, props)
	if err != nil {
		m.report(fmt.Errorf("%s: %w", event, err))
	}
	return err == nil
}

type agentHealth struct {
	freshness telemetry.Freshness
	drained   bool
	disk      reading
}

type agentCapture struct {
	health agentHealth
	at     time.Time
}

func (m *Monitor) captureAgents(ctx context.Context, captured map[string]agentCapture) {
	hosts, err := m.DB.OccupiedFleet(ctx, m.Fleet)
	if err != nil {
		m.Log.Error("telemetry snapshot failed", "err", err)
		return
	}
	now := m.Now()
	for _, h := range hosts {
		host := h.Config.Host
		current := agentHealth{h.Freshness, h.Drained, disk(freshDisks(h))}
		if last := captured[host]; last.health == current && now.Sub(last.at) < 5*time.Minute {
			continue
		}
		status := string(h.Freshness)
		if h.Freshness == telemetry.FreshnessSilent || h.Freshness == telemetry.FreshnessMissing {
			status = "offline"
		}
		props := map[string]any{"host": host, "status": status, "freshness": h.Freshness, "drained": h.Drained, "alwaysOn": h.Config.AlwaysOn}
		if current.disk != unknown {
			props["diskLow"] = current.disk == bad
		}
		if m.capture(ctx, "agent_health", props) {
			captured[host] = agentCapture{current, now}
		}
	}
}

func (m *Monitor) captureReaps(ctx context.Context, agents map[string]agentCapture) {
	m.mu.Lock()
	reaps := m.reaps
	m.reaps = nil
	m.mu.Unlock()
	for i, reap := range reaps {
		m.captureAgents(ctx, agents)
		if !m.capture(ctx, "orphan_reap", reap) {
			m.mu.Lock()
			m.reaps = append(reaps[i:], m.reaps...)
			m.mu.Unlock()
			return
		}
	}
}

func (m *Monitor) telemetry(ctx context.Context, cursor int64) {
	agents := make(map[string]agentCapture)
	sets := make(map[string]scaleset.Scale)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.captureAgents(ctx, agents)
			m.captureReaps(ctx, agents)
			for _, s := range m.Sets.Snapshots(m.Now()) {
				scale := s.Scale
				if prev, ok := sets[s.Name]; ok && prev == scale {
					continue
				}
				if m.capture(ctx, "scaleset_scale", map[string]any{"set": s.Name, "desired": scale.Desired, "running": scale.Running, "offered": scale.Offered, "capacity": scale.Capacity, "deaf": scale.Deaf}) {
					sets[s.Name] = scale
				}
			}
			rows, err := m.DB.Decisions(ctx, store.DecisionFilter{AfterID: cursor})
			if err != nil {
				m.Log.Error("read placement decisions", "err", err)
				continue
			}
			for _, row := range slices.Backward(rows) {
				m.captureAgents(ctx, agents)
				if !m.capture(ctx, "placement_decision", map[string]any{"id": row.ID, "reservationId": row.ReservationID, "workloadKind": row.WorkloadKind, "host": row.SelectedHost, "outcome": row.Outcome, "score": row.Score, "effectivePriority": row.EffectivePriority}) {
					break
				}
				cursor = row.ID
			}
		}
	}
}
