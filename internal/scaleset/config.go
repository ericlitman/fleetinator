package scaleset

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	gh "github.com/actions/scaleset"
	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
)

type config struct {
	Organization   string      `json:"organization"`
	ClientID       string      `json:"clientId"`
	InstallationID int64       `json:"installationId"`
	Sets           []setConfig `json:"scaleSets"`
}

type setConfig struct {
	OS       string   `json:"os,omitempty"`
	Name     string   `json:"name"`
	Group    string   `json:"runnerGroup"`
	Labels   []string `json:"labels"`
	CPUCores float64  `json:"cpuCores"`
	MemGB    float64  `json:"memGb"`
}

func ciKind(os string) string {
	if os == "darwin" {
		return "ci-macos"
	}
	return "ci-linux"
}

func CIResources(os string) scorer.ResourceVector {
	kind := ciKind(os)
	resources := scorer.ResourceVector{SlotKind: kind, WorkloadKind: kind}
	if os == "darwin" {
		resources.OS = "darwin"
		resources.RequiredCapabilities = []string{"fleetinator-ci"}
		resources.RequiredVolume = "/Volumes/CI"
		resources.NeedsSimulator = true
	} else {
		resources.OS = "linux"
		resources.RequiredCapabilities = []string{"containers", "fleetinator-ci"}
	}
	return resources
}

func (c setConfig) request(id int) store.CIRequest {
	resources := CIResources(c.OS)
	resources.CPUCores, resources.MemGB = c.CPUCores, c.MemGB
	return store.CIRequest{ScaleSetID: id, ScaleSetName: c.Name, Resources: resources}
}

func readConfig(path string) (config, error) {
	var c config
	f, err := os.Open(path)
	if err != nil {
		return c, err
	}
	defer func() { _ = f.Close() }()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if dec.Decode(&c) != nil || dec.Decode(new(any)) != io.EOF || !registry.HostNameRe.MatchString(c.Organization) || c.ClientID == "" || c.InstallationID <= 0 || len(c.Sets) == 0 {
		return c, errors.New("invalid scale set configuration")
	}
	seen := make(map[string]bool)
	for i := range c.Sets {
		s := &c.Sets[i]
		switch s.OS {
		case "":
			s.OS = "linux"
		case "linux", "darwin":
		default:
			return c, fmt.Errorf("scale set %q: os must be linux or darwin", s.Name)
		}
		key := strings.ToLower(s.Name)
		if seen[key] || strings.TrimSpace(s.Name) == "" || strings.TrimSpace(s.Group) == "" || len(s.Labels) == 0 || s.CPUCores <= 0 || s.MemGB <= 0 {
			return c, errors.New("each scale set requires a unique name, runner group, labels, positive cpuCores and memGb")
		}
		seen[key] = true
		for _, label := range s.Labels {
			if strings.TrimSpace(label) == "" {
				return c, errors.New("empty scale set label")
			}
		}
	}
	return c, nil
}

func New(path string, reg registry.Registry, tokens map[string]string, db *store.Store, fleet store.Fleet, agingRate float64, log *slog.Logger, reaped func(host, kind, id string)) (*Manager, error) {
	c, err := readConfig(path)
	if err != nil {
		return nil, err
	}
	client, err := gh.NewClientWithGitHubApp(gh.ClientWithGitHubAppConfig{
		GitHubConfigURL: "https://github.com/" + c.Organization,
		GitHubAppAuth:   gh.GitHubAppAuth{ClientID: c.ClientID, InstallationID: c.InstallationID, PrivateKey: os.Getenv("FLEETINATOR_GH_APP_PRIVATE_KEY")},
		SystemInfo:      gh.SystemInfo{System: "fleetinator", Subsystem: "listener"},
	})
	if err != nil {
		return nil, fmt.Errorf("invalid GitHub App credentials or organization: %s", auth.SanitizeError(err))
	}
	m := &Manager{reaped: reaped, config: c, github: client, db: db, fleet: fleet, agingRate: agingRate, log: log,
		agents: make(map[string]agentClient), wake: make(chan struct{}, 1), results: make(chan pollResult, len(c.Sets))}
	usedOS := make(map[string]bool)
	for _, s := range c.Sets {
		usedOS[s.OS] = true
	}
	for _, h := range reg.Hosts {
		base, err := auth.BuildAuthenticatedEndpointURL(h.AgentURL, "agent", "v1", "workers")
		if err == nil && (strings.Contains(base, "?") || tokens[h.Host] == "") {
			err = errors.New("requires an authenticated agent URL and token")
		}
		if err == nil {
			m.agents[h.Host] = agentClient{base: base, token: tokens[h.Host]}
		} else if usedOS[h.OS] && h.Weight > 0 && h.CISlots[ciKind(h.OS)] > 0 {
			return nil, fmt.Errorf("host %s agent: %s", h.Host, auth.SanitizeError(err))
		}
	}
	for _, s := range c.Sets {
		set := &scaleSet{cfg: s, hints: make(chan struct{}, 1)}
		set.publish()
		m.sets = append(m.sets, set)
	}
	return m, nil
}

func (m *Manager) open(ctx context.Context, cfg setConfig) (int, *gh.MessageSessionClient, error) {
	group, err := m.github.GetRunnerGroupByName(ctx, cfg.Group)
	if err != nil {
		return 0, nil, fmt.Errorf("cannot find runner group: %s", githubError(err))
	}
	set, err := m.github.GetRunnerScaleSet(ctx, group.ID, cfg.Name)
	if err != nil {
		return 0, nil, fmt.Errorf("cannot look up scale set: %s", githubError(err))
	}
	if set == nil {
		req := &gh.RunnerScaleSet{Name: cfg.Name, RunnerGroupID: group.ID, RunnerSetting: gh.RunnerSetting{DisableUpdate: true}}
		for _, label := range cfg.Labels {
			req.Labels = append(req.Labels, gh.Label{Name: label})
		}
		set, err = m.github.CreateRunnerScaleSet(ctx, req)
		if err != nil {
			return 0, nil, fmt.Errorf("cannot create scale set: %s", githubError(err))
		}
	}
	var labels []string
	for _, label := range set.Labels {
		labels = append(labels, label.Name)
	}
	if set.ID <= 0 || !strings.EqualFold(set.Name, cfg.Name) || set.RunnerGroupID != group.ID || !MatchLabels(cfg.Labels, labels) {
		return 0, nil, errors.New("scale set identity, group or labels differ from configuration")
	}
	session, err := m.github.MessageSessionClient(ctx, set.ID, "fleetinator")
	if err != nil {
		return 0, nil, fmt.Errorf("cannot open message session: %s", githubError(err))
	}
	return set.ID, session, nil
}
