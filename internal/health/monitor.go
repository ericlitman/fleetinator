package health

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/alerts"
	"github.com/ericlitman/fleetinator/internal/scaleset"
	"github.com/ericlitman/fleetinator/internal/store"
)

const interval = 5 * time.Second

type Status struct {
	Open          []string `json:"open"`
	LastSendError string   `json:"lastSendError,omitempty"`
}

type Monitor struct {
	DB     *store.Store
	Fleet  store.Fleet
	Sets   *scaleset.Manager
	Now    func() time.Time
	Log    *slog.Logger
	reaps  chan map[string]any
	mu     sync.Mutex
	status Status
}

func (m *Monitor) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
}

func (m *Monitor) report(err error) {
	m.Log.Error("health notification failed", "err", err)
	m.mu.Lock()
	m.status.LastSendError = err.Error()
	m.mu.Unlock()
}

func (m *Monitor) snapshot(ctx context.Context) (Snapshot, error) {
	hosts, err := m.DB.OccupiedFleet(ctx, m.Fleet)
	return Snapshot{Hosts: hosts, Sets: m.Sets.Snapshots(m.Now())}, err
}

func (m *Monitor) Start(ctx context.Context, wg *sync.WaitGroup) error {
	cursor, err := m.DB.LatestDecisionID(ctx)
	if err != nil {
		return err
	}
	m.reaps = make(chan map[string]any, len(m.Fleet()))
	m.status.Open = []string{}
	wg.Go(func() { m.telemetry(ctx, cursor) })
	wg.Go(func() {
		states := make(map[string]State)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				snapshot, err := m.snapshot(ctx)
				if err != nil {
					m.Log.Error("health snapshot failed", "err", err)
					for key, state := range states {
						state.Reading = unknown
						states[key] = state
					}
					continue
				}
				m.tick(ctx, states, Conditions(snapshot))
			}
		}
	})
	return nil
}

func (m *Monitor) tick(ctx context.Context, states map[string]State, conditions []Condition) {
	now := m.Now()
	open := []string{}
	for _, c := range conditions {
		prev := states[c.Key]
		next, action := Step(prev, c, now)
		if err := send(ctx, c, action); err != nil {
			m.report(fmt.Errorf("%s %s: %w", action, c.Key, err))
			next = prev
		}
		states[c.Key] = next
		if !next.Opened.IsZero() {
			open = append(open, c.Key)
		}
	}
	slices.Sort(open)
	m.mu.Lock()
	m.status.Open = open
	m.mu.Unlock()
}

func send(ctx context.Context, c Condition, action Action) error {
	if action == resolve || action == remind {
		if err := alerts.Resolve(ctx, c.Key, "Fleetinator: "+c.Key, "Closing "+c.Key); err != nil {
			return err
		}
	}
	if action == page || action == remind {
		return alerts.Page(ctx, c.Key, "low", "Fleetinator: "+c.Message, c.Message+". Check fleetinator status --json.")
	}
	return nil
}
