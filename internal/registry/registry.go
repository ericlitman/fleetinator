package registry

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
)

const SupportedVersion = 1

var HostNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

type Registry struct {
	Version       int               `json:"version"`
	Controller    string            `json:"controller,omitempty"`
	ControllerURL string            `json:"controllerUrl,omitempty"`
	TestHosts     map[string]string `json:"testHosts,omitempty"`
	Hosts         []HostConfig      `json:"hosts"`
}

type HostConfig struct {
	Host              string              `json:"host"`
	EnvironmentID     string              `json:"environmentId,omitempty"`
	SSHTarget         string              `json:"sshTarget,omitempty"`
	AgentURL          string              `json:"agentUrl,omitempty"`
	AlwaysOn          bool                `json:"alwaysOn"`
	Weight            int                 `json:"weight"`
	OS                string              `json:"os"`
	Containers        bool                `json:"containers,omitempty"`
	Capabilities      []string            `json:"capabilities,omitempty"`
	SingleCore        int                 `json:"singleCore"`
	MultiCore         int                 `json:"multiCore"`
	TotalCPUCores     int                 `json:"totalCpuCores"`
	TotalMemGB        int                 `json:"totalMemGb"`
	CapacityUnits     int                 `json:"capacityUnits"`
	HeavyRunSlots     int                 `json:"heavyRunSlots"`
	HeavyRunMinFreeGB *int                `json:"heavyRunMinFreeGb,omitempty"`
	CISlots           map[string]int      `json:"ciSlots,omitempty"`
	Accounts          map[string][]string `json:"accounts,omitempty"`
	Runners           []string            `json:"runners,omitempty"`
	Roots             []string            `json:"roots,omitempty"`
	Proofs            bool                `json:"proofs,omitempty"`
	Batches           bool                `json:"batches,omitempty"`
	Archive           bool                `json:"archive,omitempty"`
	Alerts            bool                `json:"alerts,omitempty"`
	Codex             bool                `json:"codex,omitempty"`
	Reviewer          bool                `json:"reviewer,omitempty"`
	Docker            *DockerConfig       `json:"docker,omitempty"`
	Quotas            map[string]string   `json:"quotas,omitempty"`
	SimBootGate       int                 `json:"simBootGate,omitempty"`
	Simlock           *SimlockConfig      `json:"simlock,omitempty"`
	SimUser           string              `json:"simUser,omitempty"`
}

type DockerConfig struct {
	Socket string `json:"socket"`
	Colima string `json:"colima,omitempty"`
}

type SimlockConfig struct {
	MaxRunning int  `json:"maxRunning"`
	MaxDevices int  `json:"maxDevices"`
	WarmPool   bool `json:"warmPool,omitempty"`
}

func Load(path string) (Registry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return Registry{}, fmt.Errorf("read hosts registry: %w", pathErr.Err)
		}
		return Registry{}, fmt.Errorf("read hosts registry: %w", err)
	}
	return Parse(data)
}

func Parse(data []byte) (Registry, error) {
	var reg Registry
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&reg); err != nil {
		return Registry{}, fmt.Errorf("decode hosts registry: %w", err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Registry{}, errors.New("hosts registry contains trailing content")
	}
	if err := reg.Validate(); err != nil {
		return Registry{}, err
	}
	return reg, nil
}

func (r Registry) Validate() error {
	if r.Version != SupportedVersion {
		return fmt.Errorf("hosts registry version must be %d, got %d", SupportedVersion, r.Version)
	}
	if len(r.Hosts) == 0 {
		return errors.New("hosts registry must declare at least one host")
	}
	if r.ControllerURL != "" {
		if err := validateHTTPURL(r.ControllerURL); err != nil {
			return fmt.Errorf("controllerUrl: %w", err)
		}
	}
	seen := make(map[string]bool, len(r.Hosts))
	environments := make(map[string]bool)
	for _, h := range r.Hosts {
		if !HostNameRe.MatchString(h.Host) {
			return fmt.Errorf("invalid host name %q", h.Host)
		}
		if h.Host == "operator" {
			return fmt.Errorf("host name %q is reserved for the operator token", h.Host)
		}
		if seen[h.Host] {
			return fmt.Errorf("duplicate host %q", h.Host)
		}
		seen[h.Host] = true
		if h.EnvironmentID != "" {
			if environments[h.EnvironmentID] {
				return fmt.Errorf("duplicate environmentId %q", h.EnvironmentID)
			}
			environments[h.EnvironmentID] = true
		}
		if h.OS != "linux" && h.OS != "darwin" {
			return fmt.Errorf("host %q: os must be linux or darwin, got %q", h.Host, h.OS)
		}
		if h.SimUser != "" && h.SimUser != "ericlitman" && h.SimUser != "unfret" {
			return fmt.Errorf("host %q: simUser must be ericlitman or unfret, got %q", h.Host, h.SimUser)
		}
		if h.SimUser != "" && h.OS != "darwin" {
			return fmt.Errorf("host %q: simUser requires os darwin", h.Host)
		}
		if h.Weight < 0 {
			return fmt.Errorf("host %q: weight must be >= 0, got %d", h.Host, h.Weight)
		}
		if h.AgentURL != "" {
			if err := validateHTTPURL(h.AgentURL); err != nil {
				return fmt.Errorf("host %q agentUrl: %w", h.Host, err)
			}
		}
		if h.Weight > 0 {
			if h.SingleCore <= 0 || h.MultiCore <= 0 {
				return fmt.Errorf("host %q: active host (weight=%d) requires positive singleCore and multiCore benchmarks", h.Host, h.Weight)
			}
			if h.TotalCPUCores <= 0 || h.TotalMemGB <= 0 {
				return fmt.Errorf("host %q: active host requires positive totalCpuCores and totalMemGb", h.Host)
			}
			if h.CapacityUnits <= 0 {
				return fmt.Errorf("host %q: active host requires positive capacityUnits", h.Host)
			}
			if h.HeavyRunSlots <= 0 {
				return fmt.Errorf("host %q: active host requires positive heavyRunSlots", h.Host)
			}
		}
		if h.HeavyRunMinFreeGB != nil && *h.HeavyRunMinFreeGB < 0 {
			return fmt.Errorf("host %q: heavyRunMinFreeGb must be >= 0", h.Host)
		}
		for kind, count := range h.CISlots {
			if strings.TrimSpace(kind) == "" || count < 0 {
				return fmt.Errorf("host %q: invalid ciSlots entry %q=%d", h.Host, kind, count)
			}
		}
		if h.Simlock != nil && (h.Simlock.MaxRunning < 0 || h.Simlock.MaxDevices < 0) {
			return fmt.Errorf("host %q: simlock limits must be >= 0", h.Host)
		}
	}
	return nil
}

func (r Registry) Host(name string) (HostConfig, bool) {
	for _, h := range r.Hosts {
		if h.Host == name {
			return h, true
		}
	}
	return HostConfig{}, false
}

func (r Registry) HostNames() []string {
	names := make([]string, len(r.Hosts))
	for i, h := range r.Hosts {
		names[i] = h.Host
	}
	slices.Sort(names)
	return names
}

type workflowController struct {
	Host      string               `json:"host"`
	URL       string               `json:"url"`
	TestHosts map[string]string    `json:"testHosts,omitempty"`
	Fleet     []workflowFleetEntry `json:"fleet"`
}

type workflowFleetEntry struct {
	Host          string              `json:"host"`
	EnvironmentID string              `json:"environmentId"`
	SSHTarget     string              `json:"sshTarget"`
	AlwaysOn      bool                `json:"alwaysOn"`
	Weight        int                 `json:"weight"`
	OS            string              `json:"os"`
	Containers    *bool               `json:"containers,omitempty"`
	SingleCore    int                 `json:"singleCore"`
	MultiCore     int                 `json:"multiCore"`
	HeavyRunSlots int                 `json:"heavyRunSlots"`
	Accounts      map[string][]string `json:"accounts,omitempty"`
}

func (r Registry) ExportWorkflowHosts() ([]byte, error) {
	if r.Controller == "" || r.ControllerURL == "" {
		return nil, errors.New("registry requires controller and controllerUrl for workflow-hosts export")
	}
	fleet := make([]workflowFleetEntry, 0, len(r.Hosts))
	for _, h := range r.Hosts {
		if h.EnvironmentID == "" {
			continue
		}
		sshTarget := h.SSHTarget
		if sshTarget == "" {
			sshTarget = h.Host
		}
		var containers *bool
		if h.Containers || h.OS == "linux" {
			v := h.Containers
			containers = &v
		}
		fleet = append(fleet, workflowFleetEntry{
			Host:          h.Host,
			EnvironmentID: h.EnvironmentID,
			SSHTarget:     sshTarget,
			AlwaysOn:      h.AlwaysOn,
			Weight:        h.Weight,
			OS:            h.OS,
			Containers:    containers,
			SingleCore:    h.SingleCore,
			MultiCore:     h.MultiCore,
			HeavyRunSlots: h.HeavyRunSlots,
			Accounts:      h.Accounts,
		})
	}
	out := []workflowController{{
		Host:      r.Controller,
		URL:       r.ControllerURL,
		TestHosts: r.TestHosts,
		Fleet:     fleet,
	}}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

type dataRetentionHost struct {
	OS                string            `json:"os,omitempty"`
	Host              string            `json:"host"`
	Runners           []string          `json:"runners,omitempty"`
	Roots             []string          `json:"roots,omitempty"`
	Proofs            bool              `json:"proofs"`
	Batches           bool              `json:"batches"`
	Archive           bool              `json:"archive"`
	Alerts            bool              `json:"alerts"`
	Codex             bool              `json:"codex,omitempty"`
	Reviewer          bool              `json:"reviewer,omitempty"`
	Docker            *DockerConfig     `json:"docker,omitempty"`
	Quotas            map[string]string `json:"quotas,omitempty"`
	HeavyRunSlots     int               `json:"heavyRunSlots"`
	HeavyRunMinFreeGB *int              `json:"heavyRunMinFreeGb,omitempty"`
	SimBootGate       int               `json:"simBootGate,omitempty"`
	Simlock           *SimlockConfig    `json:"simlock,omitempty"`
}

func (r Registry) ExportDataRetention() ([]byte, error) {
	var buf bytes.Buffer
	for _, h := range r.Hosts {
		entry := dataRetentionHost{
			OS:                h.OS,
			Host:              h.Host,
			Runners:           h.Runners,
			Roots:             h.Roots,
			Proofs:            h.Proofs,
			Batches:           h.Batches,
			Archive:           h.Archive,
			Alerts:            h.Alerts,
			Codex:             h.Codex,
			Reviewer:          h.Reviewer,
			Docker:            h.Docker,
			Quotas:            h.Quotas,
			HeavyRunSlots:     h.HeavyRunSlots,
			HeavyRunMinFreeGB: h.HeavyRunMinFreeGB,
			SimBootGate:       h.SimBootGate,
			Simlock:           h.Simlock,
		}
		line, err := json.Marshal(entry)
		if err != nil {
			return nil, err
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

func validateHTTPURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("invalid URL")
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		return errors.New("URL must use http or https with a hostname and no embedded credentials")
	}
	return nil
}
