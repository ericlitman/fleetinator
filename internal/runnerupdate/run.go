package runnerupdate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/alerts"
)

func alertAction(active, complete bool) string {
	if active {
		return "page"
	}
	if complete {
		return "resolve"
	}
	return ""
}

func notify(ctx context.Context, key, urgency, title, problem string, complete bool) error {
	key = "fleetinator:runner-update:" + key
	switch alertAction(problem != "", complete) {
	case "page":
		return alerts.Page(ctx, key, urgency, title, problem)
	case "resolve":
		return alerts.Resolve(ctx, key, title, "Cleared by fleetinator runner-update.")
	}
	return nil
}

func reconcile(ctx context.Context, client Operator, stamps map[string][]string, latest release) error {
	dir, err := os.MkdirTemp("", "fleetinator-runner-update-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	pins, err := cloneMain(ctx, dir)
	if err != nil {
		return err
	}
	var proposalErr error
	if latest.Tag != "" {
		proposalErr = propose(ctx, dir, pins, latest)
	}
	status, err := client.Status(ctx)
	if err != nil {
		return errors.Join(proposalErr, err)
	}
	next, planErr := nextHost(status.Hosts, stamps, pins)
	if h := next.Config; h.Host != "" {
		if err := rollout(ctx, client, dir, next, stamps, pins[h.OS]); err != nil {
			planErr = errors.Join(planErr, fmt.Errorf("%s: %w", h.Host, err))
		}
	}
	return errors.Join(proposalErr, planErr)
}

func Run(ctx context.Context, client Operator) error {
	status, failure := client.Status(ctx)
	stamps := make(map[string][]string)
	var stable []release
	var latest release
	if failure == nil {
		stable, latest, failure = releases(ctx)
		for _, s := range status.Hosts {
			h := s.Config
			if slots(h) == 0 {
				continue
			}
			versions, err := readStamps(ctx, h)
			stamps[h.Host] = versions
			if err != nil {
				failure = errors.Join(failure, fmt.Errorf("%s: %w", h.Host, err))
			}
		}
		if len(stamps) == 0 {
			failure = errors.Join(failure, errors.New("no registered CI hosts"))
		} else {
			failure = errors.Join(failure, reconcile(ctx, client, stamps, latest))
		}
	}
	complete := len(stamps) > 0 && len(stable) > 0
	var stale []string
	for name, versions := range stamps {
		since, ok := staleSince(versions, stable)
		complete = complete && ok
		if !since.IsZero() && time.Since(since) >= 20*24*time.Hour {
			stale = append(stale, fmt.Sprintf("%s behind since %s", name, since.Format(time.RFC3339)))
		}
	}
	failure = errors.Join(failure, notify(ctx, "stale", "high", "CI runners at least 20 days behind", strings.Join(stale, "\n"), complete))
	failure = errors.Join(failure, alerts.Capture(ctx, "fleetinator_runner_update_run", map[string]any{
		"latest": latest.Tag, "hosts": len(stamps), "stale": len(stale), "failed": failure != nil, "complete": complete,
	}))
	problem := ""
	if failure != nil {
		problem = failure.Error()
	}
	return errors.Join(failure, notify(ctx, "failed", "low", "CI runner update failed", problem, true))
}
