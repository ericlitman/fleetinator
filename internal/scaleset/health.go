package scaleset

import (
	"time"

	"github.com/ericlitman/fleetinator/internal/scorer"
)

type Scale struct {
	Desired, Running, Offered, Capacity int
	Deaf                                bool
}

type Snapshot struct {
	Name      string
	Request   scorer.ResourceVector
	DeafSince time.Time
	Scale     Scale
}

func (s *scaleSet) finishPoll(refreshed bool) {
	if refreshed {
		s.deafSince = time.Time{}
		s.publish()
	}
}

func (s *scaleSet) publish() {
	s.snapshot.Store(&Snapshot{Name: s.cfg.Name, Request: s.cfg.request(s.id).Resources, DeafSince: s.deafSince, Scale: s.scale})
}

func (m *Manager) Snapshots(now time.Time) []Snapshot {
	if m == nil {
		return nil
	}
	out := make([]Snapshot, len(m.sets))
	for i, s := range m.sets {
		snap := *s.snapshot.Load()
		snap.Scale.Deaf = !snap.DeafSince.IsZero() && now.Sub(snap.DeafSince) >= 5*time.Minute
		out[i] = snap
	}
	return out
}
