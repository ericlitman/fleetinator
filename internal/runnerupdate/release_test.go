package runnerupdate

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestStableReleases(t *testing.T) {
	now := time.Unix(1, 0)
	for _, tc := range []struct {
		name     string
		releases []release
		want     string
		count    int
	}{
		{"numeric versions", []release{{Tag: "v2.10.0", PublishedAt: now}, {Tag: "v2.9.9", PublishedAt: now}}, "v2.10.0", 2},
		{"skip previews", []release{{Tag: "v2.11.0", Prerelease: true}, {Tag: "v3.0.0", Draft: true}, {Tag: "v2.9.0", PublishedAt: now}}, "v2.9.0", 1},
		{"only drafts", []release{{Draft: true}}, "", 0},
		{"malformed", []release{{Tag: "v2.latest", PublishedAt: now}}, "", 0},
		{"undated", []release{{Tag: "v2.0.0"}}, "", 0},
	} {
		stable, latest, err := stableReleases(tc.releases)
		if latest.Tag != tc.want || len(stable) != tc.count || (err != nil) != (tc.count == 0) {
			t.Errorf("%s: got %s (%d stable), %v", tc.name, latest.Tag, len(stable), err)
		}
	}
}

func TestReleasePins(t *testing.T) {
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	linux := asset{"actions-runner-linux-x64-2.9.0.tar.gz", "sha256:" + a}
	mac := asset{"actions-runner-osx-arm64-2.9.0.tar.gz", "sha256:" + b}
	body := fmt.Sprintf("- %s <!-- BEGIN SHA linux-x64 -->%s<!-- END SHA linux-x64 -->\r\n- %s <!-- BEGIN SHA osx-arm64 -->%s<!-- END SHA osx-arm64 -->", linux.Name, a, mac.Name, b)
	for _, tc := range []struct {
		name, body string
		assets     []asset
		ok         bool
	}{
		{"match", body, []asset{linux, mac}, true},
		{"absent Linux", body, []asset{mac}, false},
		{"absent macOS", body, []asset{linux}, false},
		{"bare hash", body, []asset{{linux.Name, a}, mac}, false},
		{"bad digest", body, []asset{linux, {mac.Name, "sha256:" + a}}, false},
		{"wrong filename", strings.ReplaceAll(body, linux.Name, "other"), []asset{linux, mac}, false},
		{"ambiguous", body, []asset{linux, mac, mac}, false},
		{"no checksums", "", []asset{linux, mac}, false},
	} {
		pins, err := (release{Tag: "v2.9.0", Assets: tc.assets, Body: tc.body}).pins()
		if (err == nil) != tc.ok || tc.ok && (pins["linux"] != (pin{"2.9.0", a}) || pins["darwin"] != (pin{"2.9.0", b})) {
			t.Errorf("%s: got %v, %v", tc.name, pins, err)
		}
	}
}

func TestStaleSince(t *testing.T) {
	first := time.Unix(1, 0)
	later := first.Add(19 * 24 * time.Hour)
	releases := []release{{Tag: "v2.11.0", PublishedAt: later}, {Tag: "v2.10.0", PublishedAt: first}, {Tag: "v2.9.0", PublishedAt: first.Add(-time.Hour)}}
	for _, tc := range []struct {
		versions []string
		since    time.Time
		complete bool
	}{
		{[]string{"2.11.0", "2.9.0"}, first, true},
		{[]string{"2.10.0"}, later, true},
		{[]string{"2.11.0"}, time.Time{}, true},
		{[]string{"", "2.9.0"}, first, false},
		{[]string{"!missing", "2.9.0"}, first, false},
		{[]string{"unstamped:2.9.0", "2.11.0"}, first, true},
		{nil, time.Time{}, false},
	} {
		since, complete := staleSince(tc.versions, releases)
		if !since.Equal(tc.since) || complete != tc.complete {
			t.Errorf("%q: got %v, complete %t", tc.versions, since, complete)
		}
	}
}

func TestEditPin(t *testing.T) {
	for _, tc := range []struct{ platform, from, to string }{
		{"linux", "2.9.0", "2.10.0"}, {"linux", "2.10.0", "2.9.0"},
		{"darwin", "2.9.0", "2.10.0"}, {"darwin", "2.10.0", "2.9.0"},
	} {
		suffix := "\narchive=actions-runner-" + platforms[tc.platform] + "-$version.tar.gz\n"
		before := "#!/bin/bash\nversion=" + tc.from + "\ndigest=" + strings.Repeat("a", 64) + suffix
		target := pin{tc.to, strings.Repeat("b", 64)}
		got := editPin(before, target)
		p, err := readPin(got)
		if err != nil || p != target || got != "#!/bin/bash\nversion="+tc.to+"\ndigest="+target.digest+suffix {
			t.Errorf("%s: %q, %v", setupPath(tc.platform), got, err)
		}
	}
}
