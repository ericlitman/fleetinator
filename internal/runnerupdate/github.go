package runnerupdate

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/mod/semver"
)

const (
	repo   = "ericlitman/fleetinator"
	branch = "MOB-2097-runner-pins"
)

func command(ctx context.Context, dir, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", name, args[0], err)
	}
	return out, nil
}

func releases(ctx context.Context) ([]release, release, error) {
	data, err := command(ctx, "", "gh", "api", "--paginate", "--slurp", "repos/actions/runner/releases?per_page=100")
	if err != nil {
		return nil, release{}, err
	}
	var pages [][]release
	if err := json.Unmarshal(data, &pages); err != nil {
		return nil, release{}, err
	}
	return stableReleases(slices.Concat(pages...))
}

func setupPath(platform string) string { return "ops/" + platform + "/setup.sh" }

func cloneMain(ctx context.Context, dir string) (map[string]pin, error) {
	if _, err := command(ctx, "", "git", "clone", "--depth=1", "--branch=main", "https://github.com/"+repo+".git", dir); err != nil {
		return nil, err
	}
	pins := make(map[string]pin)
	for platform := range platforms {
		path := setupPath(platform)
		script, err := os.ReadFile(filepath.Join(dir, path))
		if err != nil {
			return nil, err
		}
		p, err := readPin(string(script))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		pins[platform] = p
	}
	return pins, nil
}

type pull struct {
	Number             int
	State, Title, Body string
	Mergeable          string `json:"-"`
	Head               struct{ SHA string }
}

func pinPull(ctx context.Context, tag string) (pull, error) {
	data, err := command(ctx, "", "gh", "api", "--paginate", "--slurp", "repos/"+repo+"/pulls?state=all&base=main&head=ericlitman:"+branch+"&per_page=100")
	if err != nil {
		return pull{}, err
	}
	var pages [][]pull
	if err := json.Unmarshal(data, &pages); err != nil {
		return pull{}, err
	}
	version := regexp.MustCompile(`\bv?` + regexp.QuoteMeta(tag[1:]) + `\b`)
	var open pull
	for _, page := range pages {
		for _, pr := range page {
			if pr.State == "open" {
				open = pr
			} else if version.MatchString(pr.Title + "\n" + pr.Body) {
				return pull{}, fmt.Errorf("runner %s rejected in #%d", tag, pr.Number)
			}
		}
	}
	if open.Number == 0 || !version.MatchString(open.Title+"\n"+open.Body) {
		return open, nil
	}
	data, err = command(ctx, "", "gh", "pr", "view", strconv.Itoa(open.Number), "--repo", repo, "--json", "statusCheckRollup,mergeable")
	if err != nil {
		return pull{}, err
	}
	var checks struct {
		Mergeable         string
		StatusCheckRollup []struct{ Conclusion, State string }
	}
	if err := json.Unmarshal(data, &checks); err != nil {
		return pull{}, err
	}
	for _, c := range checks.StatusCheckRollup {
		switch c.Conclusion + c.State {
		case "FAILURE", "ERROR", "CANCELLED", "TIMED_OUT", "ACTION_REQUIRED", "STARTUP_FAILURE", "STALE":
			return pull{}, fmt.Errorf("runner pin PR #%d has failing checks", open.Number)
		}
	}
	open.Mergeable = checks.Mergeable
	return open, nil
}

func propose(ctx context.Context, dir string, current map[string]pin, latest release) error {
	next, err := latest.pins()
	if err != nil {
		return err
	}
	behind := false
	for platform, p := range current {
		switch semver.Compare("v"+p.version, latest.Tag) {
		case -1:
			behind = true
		case 0:
			if p != next[platform] {
				return fmt.Errorf("%s: merged digest differs from %s", platform, latest.Tag)
			}
		case 1:
			return fmt.Errorf("%s: merged version newer than %s", platform, latest.Tag)
		}
	}
	if !behind {
		return nil
	}
	pr, err := pinPull(ctx, latest.Tag)
	if err != nil {
		return err
	}
	ref := "refs/heads/" + branch
	head := pr.Head.SHA
	if pr.Number == 0 {
		remote, err := command(ctx, dir, "git", "ls-remote", "origin", ref)
		if err != nil {
			return err
		}
		head, _, _ = strings.Cut(string(remote), "\t")
	}
	same := head != "" && pr.Mergeable != "CONFLICTING"
	if same {
		if _, err := command(ctx, dir, "git", "fetch", "--depth=1", "origin", head); err != nil {
			return err
		}
	}
	for platform, p := range next {
		path := setupPath(platform)
		if same {
			prior, err := command(ctx, dir, "git", "show", head+":"+path)
			if err != nil {
				return err
			}
			old, err := readPin(string(prior))
			same = err == nil && old == p
		}
		file := filepath.Join(dir, path)
		raw, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		if err := os.WriteFile(file, []byte(editPin(string(raw), p)), 0755); err != nil {
			return err
		}
	}
	title := "MOB-2097: update GitHub Actions runners to " + latest.Tag
	body := fmt.Sprintf("## Summary\nUpdate Linux and macOS runners to [%s](https://github.com/actions/runner/releases/tag/%s).\n\n## Evidence\nBoth asset digests match the release checksums.\n\n- Linux x64 `%s`\n- macOS arm64 `%s`\n\n## Merge Danger\nThe updater will install these pins one host at a time after merge. Revert to roll back.\n\nLinear: MOB-2097", latest.Tag, latest.Tag, next["linux"].digest, next["darwin"].digest)
	if !same {
		if _, err := command(ctx, dir, "git", "-c", "user.name=fleetinator", "-c", "user.email=fleetinator@users.noreply.github.com", "commit", "-am", title); err != nil {
			return err
		}
		if _, err := command(ctx, dir, "git", "push", "--force-with-lease="+ref+":"+head, "origin", "HEAD:"+ref); err != nil {
			return err
		}
	}
	if pr.Number == 0 {
		_, err = command(ctx, dir, "gh", "pr", "create", "--repo", repo, "--base", "main", "--head", branch, "--title", title, "--body", body)
	} else if pr.Title != title || pr.Body != body {
		_, err = command(ctx, dir, "gh", "pr", "edit", strconv.Itoa(pr.Number), "--repo", repo, "--title", title, "--body", body)
	}
	return err
}
