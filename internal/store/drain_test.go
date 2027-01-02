package store

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestDrainOwnership(t *testing.T) {
	st := openStore(t, filepath.Join(privateTempDir(t), "fleetinator.db"))
	for _, tc := range []struct {
		held, requested  string
		replace, release bool
	}{
		{"operator", RunnerUpdate, false, false},
		{"", RunnerUpdate, false, false},
		{RunnerUpdate, RunnerUpdate, false, true},
		{RunnerUpdate, "operator", true, false},
		{RunnerUpdate, "", true, true},
		{"operator", "", true, true},
		{"operator", "operator", true, true},
	} {
		var replace, release bool
		err := st.db.QueryRow(`SELECT (`+replaceDrain+`), (SELECT `+releaseDrain+` FROM (SELECT ?1 AS reason))
 FROM (SELECT ?2 AS reason) AS excluded`, tc.held, tc.requested).Scan(&replace, &release)
		if err != nil || replace != tc.replace || release != tc.release {
			t.Errorf("%+v: replace %t release %t: %v", tc, replace, release, err)
		}
		host := tc.held + ">" + tc.requested
		var drainedAt int64
		err = errors.Join(
			st.Drain(t.Context(), host, tc.held, testNow),
			st.Drain(t.Context(), host, tc.requested, testNow.Add(time.Hour)),
			st.db.QueryRow(`SELECT drained_at FROM host_drains WHERE host = ?`, host).Scan(&drainedAt),
		)
		if err != nil || drainedAt != testNow.UnixNano() {
			t.Errorf("%+v: drained at %v: %v", tc, time.Unix(0, drainedAt).UTC(), err)
		}
	}
}
