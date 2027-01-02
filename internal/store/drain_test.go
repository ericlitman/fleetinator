package store

import (
	"database/sql"
	"testing"
)

func TestDrainOwnership(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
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
		err := db.QueryRow(`SELECT (`+replaceDrain+`), (SELECT `+releaseDrain+` FROM (SELECT ?1 AS reason))
 FROM (SELECT ?2 AS reason) AS excluded`, tc.held, tc.requested).Scan(&replace, &release)
		if err != nil || replace != tc.replace || release != tc.release {
			t.Errorf("%+v: replace %t release %t: %v", tc, replace, release, err)
		}
	}
}
