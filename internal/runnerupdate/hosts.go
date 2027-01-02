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

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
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
  echo "!missing"
 elif [ -f "$runner/.fleetinator-version" ]; then
  version=$(cat "$runner/.fleetinator-version")
  printf '%s\n' "$version"
 else
  echo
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
	if i := slices.Index(stamps, "!missing"); i >= 0 {
		return nil, fmt.Errorf("missing runner directory for slot %d", i+1)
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

func hasPeer(hosts []server.HostStatus, h registry.HostConfig) bool {
	return slices.ContainsFunc(hosts, func(peer server.HostStatus) bool {
		return peer.Config.Host != h.Host && peer.Config.OS == h.OS && slots(peer.Config) > 0 &&
			!peer.Drained && peer.UnknownCount == 0 && supervised(peer)
	})
}

func matches(h registry.HostConfig, stamps []string, p pin) bool {
	return len(stamps) == slots(h) && !slices.ContainsFunc(stamps, func(v string) bool { return v != p.version })
}

func nextHost(hosts []server.HostStatus, stamps map[string][]string, pins map[string]pin) (registry.HostConfig, error) {
	var next registry.HostConfig
	var blocked error
	for _, s := range hosts {
		h := s.Config
		if slots(h) == 0 {
			continue
		}
		held := s.DrainReason == store.RunnerUpdate
		if held && stamps[h.Host] == nil {
			return registry.HostConfig{}, nil
		}
		if !held && (s.Drained || stamps[h.Host] == nil || matches(h, stamps[h.Host], pins[h.OS])) {
			continue
		}
		if !hasPeer(hosts, h) {
			blocked = fmt.Errorf("%s: no healthy CI peer", h.Host)
			if held {
				return registry.HostConfig{}, blocked
			}
			continue
		}
		if held {
			return h, nil
		}
		if next.Host == "" {
			next = h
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

func rollout(ctx context.Context, client Operator, dir string, h registry.HostConfig, stamps map[string][]string, p pin) error {
	if err := client.SetDrained(ctx, h.Host, true); err != nil {
		return err
	}
	status, _, err := heldStatus(ctx, client, h)
	if err != nil {
		return err
	}
	if !idle(status.CIRunners, h.Host) {
		return nil
	}
	if !hasPeer(status.Hosts, h) {
		return errors.New("no healthy CI peer")
	}
	if err := install(ctx, dir, h); err != nil {
		return err
	}
	stamps[h.Host], err = readStamps(ctx, h)
	if err != nil {
		return err
	}
	if !matches(h, stamps[h.Host], p) {
		return fmt.Errorf("expected runner %s in all %d slots", p.version, slots(h))
	}
	_, s, err := heldStatus(ctx, client, h)
	if err != nil {
		return err
	}
	if !supervised(s) {
		return errors.New("missing fresh CI supervision after setup")
	}
	return client.SetDrained(ctx, h.Host, false)
}
