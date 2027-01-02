package scaleset

import (
	"testing"
	"time"
)

func TestDeafSince(t *testing.T) {
	first := time.Unix(100, 0)
	for _, tc := range []struct {
		name                     string
		streak, canceled, failed bool
		want                     pollHealth
	}{
		{"open fails", false, false, true, pollHealth{first, true}},
		{"poll fails again", true, false, true, pollHealth{first, true}},
		{"capacity changed", false, true, false, pollHealth{}},
		{"capacity changed during outage", true, true, false, pollHealth{first, true}},
		{"poll recovered", true, false, false, pollHealth{}},
		{"poll succeeded", false, false, false, pollHealth{}},
	} {
		if got := (pollHealth{first, tc.streak}).finish(tc.canceled, tc.failed); got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
	set := &scaleSet{polls: pollHealth{since: first}}
	set.publish()
	m := &Manager{sets: []*scaleSet{set}}
	for _, age := range []time.Duration{5*time.Minute - time.Nanosecond, 5 * time.Minute} {
		if got := m.Snapshots(first.Add(age))[0]; got.Scale.Deaf != (age == 5*time.Minute) || got.DeafSince != first {
			t.Errorf("poll in progress for %v: %+v", age, got)
		}
	}
}
