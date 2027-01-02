package runnerupdate

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"golang.org/x/mod/semver"
)

var platforms = map[string]string{"linux": "linux-x64", "darwin": "osx-arm64"}

type asset struct {
	Name   string
	Digest string
}

type release struct {
	Tag         string    `json:"tag_name"`
	PublishedAt time.Time `json:"published_at"`
	Draft       bool
	Prerelease  bool
	Body        string
	Assets      []asset
}

type pin struct{ version, digest string }

func validVersion(v string) bool {
	tag := "v" + v
	return semver.Canonical(tag) == tag && semver.Prerelease(tag) == ""
}

func stableReleases(all []release) ([]release, release, error) {
	var stable []release
	var latest release
	for _, r := range all {
		if r.Draft || r.Prerelease {
			continue
		}
		if !strings.HasPrefix(r.Tag, "v") || !validVersion(r.Tag[1:]) || r.PublishedAt.IsZero() {
			return nil, release{}, fmt.Errorf("invalid stable release %q", r.Tag)
		}
		stable = append(stable, r)
		if semver.Compare(r.Tag, latest.Tag) > 0 {
			latest = r
		}
	}
	if len(stable) == 0 {
		return nil, release{}, errors.New("no stable runner releases")
	}
	return stable, latest, nil
}

func staleSince(stamps []string, releases []release) (time.Time, bool) {
	complete := len(stamps) > 0 && len(releases) > 0
	oldest := ""
	for _, stamp := range stamps {
		v := strings.TrimPrefix(stamp, unstamped)
		if !validVersion(v) {
			complete = false
			continue
		}
		if oldest == "" || semver.Compare("v"+v, oldest) < 0 {
			oldest = "v" + v
		}
	}
	var since time.Time
	for _, r := range releases {
		if oldest != "" && semver.Compare(r.Tag, oldest) > 0 && (since.IsZero() || r.PublishedAt.Before(since)) {
			since = r.PublishedAt
		}
	}
	return since, complete
}

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (r release) pins() (map[string]pin, error) {
	version := strings.TrimPrefix(r.Tag, "v")
	pins := make(map[string]pin)
	for os, arch := range platforms {
		name := "actions-runner-" + arch + "-" + version + ".tar.gz"
		var digest string
		count := 0
		for _, a := range r.Assets {
			if a.Name == name {
				count++
				var ok bool
				digest, ok = strings.CutPrefix(a.Digest, "sha256:")
				if !ok {
					return nil, fmt.Errorf("%s: missing SHA-256", name)
				}
			}
		}
		prefix := "- " + name + " <!-- BEGIN SHA " + arch + " -->"
		checksum := prefix + digest + "<!-- END SHA " + arch + " -->"
		if count != 1 || !sha256Hex.MatchString(digest) || strings.Count(r.Body, prefix) != 1 || !strings.Contains(r.Body, checksum) {
			return nil, fmt.Errorf("%s: missing or inconsistent release checksums", name)
		}
		pins[os] = pin{version, digest}
	}
	return pins, nil
}

var versionLine = regexp.MustCompile(`(?m)^version=(.*)$`)
var digestLine = regexp.MustCompile(`(?m)^digest=(.*)$`)

func readPin(script string) (pin, error) {
	v, d := versionLine.FindAllStringSubmatch(script, -1), digestLine.FindAllStringSubmatch(script, -1)
	if len(v) != 1 || len(d) != 1 || !validVersion(v[0][1]) || !sha256Hex.MatchString(d[0][1]) {
		return pin{}, errors.New("expected one runner version and SHA-256 pin")
	}
	return pin{v[0][1], d[0][1]}, nil
}

func editPin(script string, p pin) string {
	return digestLine.ReplaceAllLiteralString(versionLine.ReplaceAllLiteralString(script, "version="+p.version), "digest="+p.digest)
}
