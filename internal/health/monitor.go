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
	mu     sync.Mutex
	reaps  []map[string]any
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
	m.status.Open = []string{}
	wg.Go(func() { m.telemetry(ctx, cursor) })
	wg.Go(func() { m.watch(ctx, wg) })
	return nil
}

type delivery struct {
	key      string
	opened   time.Time
	resolved bool
	err      error
}

func (m *Monitor) watch(ctx context.Context, wg *sync.WaitGroup) {
	states := make(map[string]State)
	deliveries := make(chan delivery)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-deliveries:
			if d.err != nil {
				m.report(d.err)
			}
			state := states[d.key]
			state.Opened, state.Resolved, state.Sending = d.opened, d.resolved, false
			states[d.key] = state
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
			now := m.Now()
			for _, c := range Conditions(snapshot) {
				state, action := Step(states[c.Key], c, now)
				states[c.Key] = state
				if action == "" {
					continue
				}
				wg.Go(func() {
					d := send(ctx, c, action, state, now)
					select {
					case deliveries <- d:
					case <-ctx.Done():
					}
				})
			}
		}
		open := []string{}
		for key, state := range states {
			if !state.Opened.IsZero() {
				open = append(open, key)
			}
		}
		slices.Sort(open)
		m.mu.Lock()
		m.status.Open = open
		m.mu.Unlock()
	}
}

func send(ctx context.Context, c Condition, action Action, state State, now time.Time) delivery {
	d := delivery{key: c.Key, opened: state.Opened, resolved: state.Resolved}
	if action == resolve || action == remind {
		if err := alerts.Resolve(ctx, c.Key, "Fleetinator: "+c.Key, "Closing "+c.Key); err != nil {
			d.err = fmt.Errorf("%s %s: %w", action, c.Key, err)
			return d
		}
		d.opened, d.resolved = time.Time{}, action == resolve
	}
	if action == page || action == remind {
		if err := alerts.Page(ctx, c.Key, "low", "Fleetinator: "+c.Message, c.Message+". Check fleetinator status --json."); err != nil {
			d.err = fmt.Errorf("%s %s: %w", action, c.Key, err)
			return d
		}
		d.opened, d.resolved = now, false
	}
	return d
}
