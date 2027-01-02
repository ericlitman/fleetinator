package health

import (
	"context"
	"fmt"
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

func (m *Monitor) capture(ctx context.Context, event string, props map[string]any) {
	if err := alerts.Capture(ctx, "fleetinator_"+event, props); err != nil {
		m.report(fmt.Errorf("%s: %w", event, err))
	}
}

type agentHealth struct {
	freshness telemetry.Freshness
	drained   bool
	disk      reading
}

func (m *Monitor) telemetry(ctx context.Context, cursor int64) {
	agents := make(map[string]agentHealth)
	sets := make(map[string]scaleset.Scale)
	var heartbeat time.Time
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.mu.Lock()
			reaps := m.reaps
			m.reaps = nil
			m.mu.Unlock()
			for _, reap := range reaps {
				m.capture(ctx, "orphan_reap", reap)
			}
			snap, err := m.snapshot(ctx)
			if err != nil {
				m.Log.Error("telemetry snapshot failed", "err", err)
				continue
			}
			now := m.Now()
			due := !now.Before(heartbeat)
			if due {
				heartbeat = now.Add(5 * time.Minute)
			}
			for _, h := range snap.Hosts {
				host := h.Config.Host
				current := agentHealth{h.Freshness, h.Drained, disk(h)}
				if !due && agents[host] == current {
					continue
				}
				agents[host] = current
				status := string(h.Freshness)
				if h.Freshness == telemetry.FreshnessSilent || h.Freshness == telemetry.FreshnessMissing {
					status = "offline"
				}
				props := map[string]any{"host": host, "status": status, "freshness": h.Freshness, "drained": h.Drained, "alwaysOn": h.Config.AlwaysOn}
				if current.disk != unknown {
					props["diskLow"] = current.disk == bad
				}
				m.capture(ctx, "agent_health", props)
			}
			for _, s := range snap.Sets {
				scale := s.Scale
				if prev, ok := sets[s.Name]; ok && prev == scale {
					continue
				}
				sets[s.Name] = scale
				m.capture(ctx, "scaleset_scale", map[string]any{"set": s.Name, "desired": scale.Desired, "running": scale.Running, "offered": scale.Offered, "capacity": scale.Capacity, "deaf": scale.Deaf})
			}
			rows, err := m.DB.Decisions(ctx, store.DecisionFilter{AfterID: cursor})
			if err != nil {
				m.Log.Error("read placement decisions", "err", err)
				continue
			}
			for i := len(rows) - 1; i >= 0; i-- {
				row := rows[i]
				m.capture(ctx, "placement_decision", map[string]any{"id": row.ID, "reservationId": row.ReservationID, "workloadKind": row.WorkloadKind, "host": row.SelectedHost, "outcome": row.Outcome, "score": row.Score, "effectivePriority": row.EffectivePriority})
				cursor = row.ID
			}
		}
	}
}
