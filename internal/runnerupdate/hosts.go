package runnerupdate

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scaleset"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const (
	missing   = "!missing"
	unstamped = "unstamped:"
)

type Operator interface {
	Status(context.Context) (server.StatusResponse, error)
	SetDrained(context.Context, string, bool) error
}

func slots(h registry.HostConfig) int {
	if h.OS == "darwin" {
		return h.CISlots["ci-macos"]
	}
	return h.CISlots["ci-linux"]
}

func ssh(ctx context.Context, h registry.HostConfig, script string) *exec.Cmd {
	return exec.CommandContext(ctx, "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5", "--", cmp.Or(h.SSHTarget, h.Host), script)
}

func eachSlot(h registry.HostConfig, action string) string {
	root := "/var/lib/fleetinator/ci-slots"
	if h.OS == "darwin" {
		root = "/Volumes/CI/slots"
	}
	return fmt.Sprintf(`set -eu
k=1
while [ "$k" -le %d ]; do
 runner=%s/$k/runner
 %s
 k=$((k+1))
done
`, slots(h), root, action)
}

func readStamps(ctx context.Context, h registry.HostConfig) ([]string, error) {
	data, err := ssh(ctx, h, eachSlot(h, `if [ ! -d "$runner" ]; then
  echo "`+missing+`"
 elif [ -f "$runner/.fleetinator-version" ]; then
  version=$(cat "$runner/.fleetinator-version")
  printf '%s\n' "$version"
 else
  version=$(sed -n 's/.*"Runner\.Listener\/\([0-9][0-9.]*\)".*/\1/p' "$runner/bin/Runner.Listener.deps.json" | head -n 1)
  echo "${version:+`+unstamped+`$version}"
 fi`)).Output()
	if err != nil {
		return nil, fmt.Errorf("read runner stamps over SSH: %w", err)
	}
	return parseStamps(string(data), slots(h))
}

func parseStamps(data string, count int) ([]string, error) {
	stamps := strings.Split(strings.TrimSuffix(data, "\n"), "\n")
	if !strings.HasSuffix(data, "\n") || len(stamps) != count {
		return nil, fmt.Errorf("expected %d runner stamps, got %d", count, len(stamps))
	}
	if i := slices.Index(stamps, missing); i >= 0 {
		return stamps, fmt.Errorf("missing runner directory for slot %d", i+1)
	}
	return stamps, nil
}

func install(ctx context.Context, dir string, h registry.HostConfig) error {
	archive, err := command(ctx, dir, "git", "archive", "origin/main:ops/"+h.OS)
	if err != nil {
		return err
	}
	setup := `sudo -n bash "$work/setup.sh" "$(id -un)"`
	if h.OS == "darwin" {
		setup = `bash "$work/setup.sh" ` + h.Host
	}
	script := eachSlot(h, `[ -d "$runner" ]`) + fmt.Sprintf(`work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
tar -xf - -C "$work"
%s %d`, setup, slots(h))
	cmd := ssh(ctx, h, script)
	cmd.Stdin = bytes.NewReader(archive)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("install %s runner: %w", h.OS, err)
	}
	return nil
}

func supervised(h server.HostStatus) bool {
	return h.Freshness == telemetry.FreshnessFresh && h.Telemetry != nil && h.Telemetry.CISupervised
}

func acceptsCIWhenIdle(s server.HostStatus) bool {
	if s.Telemetry == nil {
		return false
	}
	idle := *s.Telemetry
	idle.Pressure = nil
	if idle.CPUUsedPercent != nil {
		idle.CPUUsedPercent = new(0.0)
	}
	if idle.MemAvailRatio != nil {
		idle.MemAvailRatio = new(1.0)
	}
	if idle.Simlock != nil {
		idle.Simlock = &telemetry.SimlockStatus{MaxRunning: idle.Simlock.MaxRunning}
	}
	host := scorer.Host{Config: s.Config, Freshness: s.Freshness, Report: &idle, Drained: s.Drained}
	return scorer.Pick(scaleset.CIResources(s.Config.OS), []scorer.Host{host}).Outcome == scorer.OutcomePlaced
}

func hasPeer(hosts []server.HostStatus, h registry.HostConfig) bool {
	return slices.ContainsFunc(hosts, func(peer server.HostStatus) bool {
		return peer.Config.Host != h.Host && peer.Config.OS == h.OS && peer.UnknownCount == 0 && acceptsCIWhenIdle(peer)
	})
}

func matches(h registry.HostConfig, stamps []string, p pin) bool {
	return len(stamps) == slots(h) && !slices.ContainsFunc(stamps, func(v string) bool { return v != p.version })
}

func inventoried(stamps []string) bool {
	return len(stamps) > 0 && !slices.Contains(stamps, missing)
}

func nextHost(hosts []server.HostStatus, stamps map[string][]string, pins map[string]pin) (server.HostStatus, error) {
	var next server.HostStatus
	var blocked error
	for _, s := range hosts {
		h := s.Config
		if slots(h) == 0 {
			continue
		}
		if s.DrainReason == store.RunnerUpdate {
			if !inventoried(stamps[h.Host]) {
				return server.HostStatus{}, nil
			}
			return s, nil
		}
		if s.Drained || !inventoried(stamps[h.Host]) || matches(h, stamps[h.Host], pins[h.OS]) {
			continue
		}
		if !hasPeer(hosts, h) {
			blocked = fmt.Errorf("%s: no healthy CI peer", h.Host)
			continue
		}
		if next.Config.Host == "" {
			next = s
		}
	}
	return next, blocked
}

func idle(runners []store.CIRunner, name string) bool {
	for _, r := range runners {
		if r.Host == name && r.WorkerState != store.WorkerExited && r.WorkerState != store.WorkerForceReleased {
			return false
		}
	}
	return true
}

func heldStatus(ctx context.Context, client Operator, h registry.HostConfig) (server.StatusResponse, server.HostStatus, error) {
	status, err := client.Status(ctx)
	if err != nil {
		return status, server.HostStatus{}, err
	}
	for _, s := range status.Hosts {
		if s.Config.Host == h.Host && s.Drained && s.DrainReason == store.RunnerUpdate && s.Config.OS == h.OS &&
			slots(s.Config) == slots(h) && s.Config.SSHTarget == h.SSHTarget {
			return status, s, nil
		}
	}
	return status, server.HostStatus{}, errors.New("runner-update drain or host configuration changed")
}

func rollout(ctx context.Context, client Operator, dir string, next server.HostStatus, stamps map[string][]string, p pin) error {
	h := next.Config
	if err := client.SetDrained(ctx, h.Host, true); err != nil {
		return err
	}
	status, _, err := heldStatus(ctx, client, h)
	if err != nil {
		return err
	}
	if next.DrainReason != store.RunnerUpdate && !hasPeer(status.Hosts, h) {
		return errors.Join(errors.New("no healthy CI peer"), client.SetDrained(ctx, h.Host, false))
	}
	if !idle(status.CIRunners, h.Host) {
		return nil
	}
	if err := install(ctx, dir, h); err != nil {
		return err
	}
	installed, _, err := heldStatus(ctx, client, h)
	if err != nil {
		return err
	}
	stamps[h.Host], err = readStamps(ctx, h)
	if err != nil {
		return err
	}
	if !matches(h, stamps[h.Host], p) {
		return fmt.Errorf("expected runner %s in all %d slots", p.version, slots(h))
	}
	wait, cancel := context.WithTimeout(ctx, telemetry.StaleAfter)
	defer cancel()
	for {
		_, s, err := heldStatus(ctx, client, h)
		if err != nil {
			return err
		}
		if supervised(s) && s.ReceivedAt != nil && s.ReceivedAt.After(installed.GeneratedAt) {
			return client.SetDrained(ctx, h.Host, false)
		}
		select {
		case <-wait.Done():
			return errors.New("missing fresh CI supervision after setup")
		case <-time.After(time.Second):
		}
	}
}
