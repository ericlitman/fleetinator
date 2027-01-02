package scaleset

import (
	"testing"
	"time"
)

func TestDeafSince(t *testing.T) {
	first := time.Unix(100, 0)
	for _, tc := range []struct {
		name      string
		refreshed bool
		want      time.Time
	}{
		{"canceled without a response", false, first},
		{"poll succeeded", true, time.Time{}},
	} {
		set := &scaleSet{deafSince: first}
		set.finishPoll(tc.refreshed)
		if set.deafSince != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, set.deafSince, tc.want)
		}
	}
	set := &scaleSet{deafSince: first}
	set.publish()
	m := &Manager{sets: []*scaleSet{set}}
	for _, age := range []time.Duration{5*time.Minute - time.Nanosecond, 5 * time.Minute} {
		if got := m.Snapshots(first.Add(age))[0]; got.Scale.Deaf != (age == 5*time.Minute) || got.DeafSince != first {
			t.Errorf("poll in progress for %v: %+v", age, got)
		}
	}
}
