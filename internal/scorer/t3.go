package scorer

import (
	"cmp"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/telemetry"
)

type T3Requirements struct {
	Repo                    string                         `json:"repo"`
	CheckoutDir             string                         `json:"checkoutDir"`
	ControllerHost          string                         `json:"controllerHost"`
	ControllerEnvironmentID string                         `json:"controllerEnvironmentId"`
	RetainedEnvironmentID   string                         `json:"retainedEnvironmentId,omitempty"`
	PreferredProjects       map[string]string              `json:"preferredProjects,omitempty"`
	AccountsByHost          map[string]map[string][]string `json:"accountsByHost,omitempty"`
	Requirements            []ModelRequirement             `json:"requirements"`
}

type ModelRequirement struct {
	DriverKind  string `json:"driverKind"`
	Model       string `json:"model"`
	Match       string `json:"match"`
	OptionID    string `json:"optionId,omitempty"`
	OptionValue any    `json:"optionValue,omitempty"`
}

type ProviderInstance struct {
	DriverKind         string                    `json:"driverKind"`
	ProviderInstanceID string                    `json:"providerInstanceId"`
	AdvertisedModels   []telemetry.ProviderModel `json:"advertisedModels"`
}

type T3LaunchTarget struct {
	EnvironmentID     string                        `json:"environmentId"`
	SSHTarget         string                        `json:"sshTarget"`
	ProjectID         string                        `json:"projectId,omitempty"`
	ProjectPath       string                        `json:"projectPath"`
	LinkAccess        string                        `json:"linkAccess"`
	ProviderInstances map[string][]ProviderInstance `json:"providerInstances"`
}

func t3Failure(rep *telemetry.T3Report, hostSampledAt time.Time) string {
	switch {
	case rep == nil:
		return "T3 telemetry is missing"
	case rep.Error != "":
		return "T3 probe failed: " + rep.Error
	case rep.SampledAt.IsZero() || hostSampledAt.Sub(rep.SampledAt) > telemetry.StaleAfter:
		return "T3 telemetry is stale"
	}
	return ""
}

func t3ImpossibleReason(t T3Requirements, h Host) string {
	switch env := h.Config.EnvironmentID; {
	case env == "":
		return "no T3 environment configured"
	case t.RetainedEnvironmentID != "" && t.RetainedEnvironmentID != env:
		return "T3 environment ID does not match"
	case h.ControllerHost != "" && h.ControllerHost != t.ControllerHost:
		return fmt.Sprintf("controller is %q, request requires %q", h.ControllerHost, t.ControllerHost)
	}
	return ""
}

func ResolveT3Target(req ResourceVector, h Host) (T3LaunchTarget, CandidateStatus, string) {
	var target T3LaunchTarget
	t, cfg := req.T3, h.Config
	if reason := t3ImpossibleReason(*t, h); reason != "" {
		return target, StatusImpossible, reason
	}
	if h.Shhwitch != nil && h.Shhwitch.State == "disconnected" {
		return target, StatusImpossible, "shhwitch reports T3 disconnected"
	}
	if h.Report == nil {
		return target, StatusUnavailable, "T3 telemetry is missing"
	}
	if reason := t3Failure(h.Report.T3, h.Report.SampledAt); reason != "" {
		return target, StatusUnavailable, reason
	}
	if h.Report.T3.EnvironmentID != cfg.EnvironmentID {
		return target, StatusImpossible, "T3 environment ID does not match"
	}
	controller := h.Report.T3
	if cfg.Host != t.ControllerHost {
		controller = h.ControllerT3
		if h.ControllerFreshness != telemetry.FreshnessFresh {
			return target, StatusUnavailable, "controller telemetry is not fresh"
		}
		if reason := t3Failure(controller, h.ControllerSampledAt); reason != "" {
			return target, StatusUnavailable, "controller " + reason
		}
		if !slices.ContainsFunc(controller.Links, func(link telemetry.T3Link) bool {
			return link.EnvironmentID == cfg.EnvironmentID && link.Access == "full-access" && link.ExpiresAt.After(h.Now)
		}) {
			return target, StatusImpossible, "no unexpired full-access T3 link"
		}
	}
	if controller.EnvironmentID != t.ControllerEnvironmentID {
		return target, StatusImpossible, "controller environment ID does not match"
	}
	project, ok := selectProject(h.Report.T3.Projects, t.Repo, t.CheckoutDir, t.PreferredProjects[cfg.Host], req.RetainedHost == cfg.Host)
	if !ok {
		return target, StatusImpossible, "missing or ambiguous T3 checkout for " + t.Repo
	}
	accounts, ok := t.AccountsByHost[cfg.Host]
	if !ok {
		accounts = cfg.Accounts
	}
	providers := make(map[string][]ProviderInstance)
	for _, requirement := range t.Requirements {
		driver := requirement.DriverKind
		if len(providers[driver]) > 0 {
			continue
		}
		if len(accounts[driver]) == 0 {
			return target, StatusImpossible, "no named accounts for " + driver
		}
		if h.Shhwitch == nil {
			return target, StatusUnavailable, "shhwitch unavailable for " + driver
		}
		if h.Shhwitch.EnvironmentID != "" && h.Shhwitch.EnvironmentID != cfg.EnvironmentID {
			return target, StatusImpossible, "shhwitch environment ID does not match"
		}
		providers[driver] = providerInstances(driver, accounts[driver], h.Shhwitch.Pools[driver], t.Requirements)
		if len(providers[driver]) == 0 {
			return target, StatusImpossible, "no runnable provider for " + driver
		}
	}
	return T3LaunchTarget{
		EnvironmentID: cfg.EnvironmentID, SSHTarget: cmp.Or(cfg.SSHTarget, cfg.Host),
		ProjectID: project.ProjectID, ProjectPath: project.WorkspaceRoot,
		LinkAccess: "full-access", ProviderInstances: providers,
	}, StatusEligible, ""
}

func selectProject(projects []telemetry.T3Project, repo, dir, preferred string, retained bool) (telemetry.T3Project, bool) {
	key := "github.com/" + strings.ToLower(repo)
	byPath := make(map[string]telemetry.T3Project)
	for _, project := range projects {
		if project.CanonicalKey != key {
			continue
		}
		id := byPath[project.WorkspaceRoot].ProjectID
		if id == "" || project.ProjectID != "" && project.ProjectID < id {
			byPath[project.WorkspaceRoot] = project
		}
	}
	if preferred != "" {
		if project, ok := byPath[preferred]; ok || retained {
			return project, ok
		}
	}
	for _, path := range slices.Sorted(maps.Keys(byPath)) {
		if len(byPath) == 1 || strings.HasSuffix(path, "/projects/"+dir) {
			return byPath[path], path != ""
		}
	}
	return telemetry.T3Project{}, false
}

func providerInstances(driver string, ids []string, pool []telemetry.ShhwitchPoolAccount, requirements []ModelRequirement) []ProviderInstance {
	var runnable, standby []ProviderInstance
	for _, id := range ids {
		index := slices.IndexFunc(pool, func(a telemetry.ShhwitchPoolAccount) bool { return a.InstanceID == id })
		if index < 0 {
			continue
		}
		a := pool[index]
		switch a.Reason {
		case "email_mismatch", "duplicate_instance", "not_authenticated", "unavailable", "missing_provider":
			continue
		}
		if a.Availability == "unavailable" {
			continue
		}
		entry := ProviderInstance{DriverKind: driver, ProviderInstanceID: id, AdvertisedModels: slices.Clone(a.Models)}
		for i := range entry.AdvertisedModels {
			if entry.AdvertisedModels[i].Options == nil {
				entry.AdvertisedModels[i].Options = []telemetry.ProviderModelOption{}
			}
		}
		satisfies := !slices.ContainsFunc(requirements, func(r ModelRequirement) bool {
			return r.DriverKind == driver && !slices.ContainsFunc(a.Models, r.matches)
		})
		if !a.Enabled {
			if len(a.Models) == 0 || satisfies {
				standby = append(standby, entry)
			}
			continue
		}
		if !a.Installed || a.Status != "ready" && a.Status != "warning" {
			continue
		}
		if a.AuthStatus != "" && a.AuthStatus != "authenticated" {
			continue
		}
		if satisfies {
			runnable = append(runnable, entry)
		}
	}
	if len(runnable) == 0 {
		return nil
	}
	for i := range standby {
		if len(standby[i].AdvertisedModels) == 0 {
			standby[i].AdvertisedModels = runnable[0].AdvertisedModels
		}
	}
	return append(runnable, standby...)
}

var opusID = regexp.MustCompile(`^claude-opus-[a-z0-9][a-z0-9.-]*$`)

func (r ModelRequirement) matches(m telemetry.ProviderModel) bool {
	if r.Match == "opus-family" {
		if !opusID.MatchString(m.ID) {
			return false
		}
	} else if m.ID != r.Model {
		return false
	}
	return r.OptionID == "" || slices.ContainsFunc(m.Options, func(o telemetry.ProviderModelOption) bool {
		return o.ID == r.OptionID && slices.ContainsFunc(o.Values, func(v any) bool { return reflect.DeepEqual(v, r.OptionValue) })
	})
}

type WorkflowLease struct {
	Host          string
	LeaseID       string
	EnvironmentID string
	DeliveryRunID string
	ActiveRunIDs  []string
}

func AttributeWorkflowHolders(rep *telemetry.HostReport, leases []WorkflowLease) {
	if len(leases) == 0 {
		return
	}
	rep.HeavySlotHolders = slices.Clone(rep.HeavySlotHolders)
	for i, h := range rep.HeavySlotHolders {
		if h.LeaseID != "" || h.Malformed || h.WorkflowRunID == "" || h.WorkflowEnvironmentID == "" {
			continue
		}
		for _, lease := range leases {
			if lease.Host == rep.Host && lease.EnvironmentID == h.WorkflowEnvironmentID && (lease.DeliveryRunID == h.WorkflowRunID || slices.Contains(lease.ActiveRunIDs, h.WorkflowRunID)) {
				rep.HeavySlotHolders[i].LeaseID = lease.LeaseID
				break
			}
		}
	}
}
