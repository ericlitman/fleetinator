package scorer

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func TestResolveT3Target(t *testing.T) {
	now := time.Unix(1800000000, 0)
	const primary = "/a/projects/repo"
	const other = "/alt"
	idsByPath := map[string]string{primary: "main", other: "alt", "/b/projects/repo": "second"}
	project := func(path string) telemetry.T3Project {
		return telemetry.T3Project{ProjectID: idsByPath[path], WorkspaceRoot: path, CanonicalKey: "github.com/org/repo"}
	}
	for name, tc := range map[string]struct {
		change func(*ResourceVector, *Host)
		status CandidateStatus
		path   string
	}{
		"sorted checkout": {nil, StatusEligible, primary},
		"preferred":       {func(r *ResourceVector, _ *Host) { r.T3.PreferredProjects = map[string]string{"worker": other} }, StatusEligible, other},
		"preferred gone":  {func(r *ResourceVector, _ *Host) { r.T3.PreferredProjects = map[string]string{"worker": "/gone"} }, StatusEligible, primary},
		"retained project gone": {func(r *ResourceVector, _ *Host) {
			r.RetainedHost = "worker"
			r.T3.PreferredProjects = map[string]string{"worker": "/gone"}
		}, StatusImpossible, ""},
		"sole": {func(_ *ResourceVector, h *Host) { h.Report.T3.Projects = []telemetry.T3Project{project(other)} }, StatusEligible, other},
		"duplicate path": {func(_ *ResourceVector, h *Host) {
			empty, later := project(other), project(other)
			empty.ProjectID, later.ProjectID = "", "z"
			h.Report.T3.Projects = []telemetry.T3Project{empty, later, project(other), later, empty}
		}, StatusEligible, other},
		"shared ID across paths": {func(_ *ResourceVector, h *Host) {
			second := project("/another")
			second.ProjectID = project(other).ProjectID
			h.Report.T3.Projects = []telemetry.T3Project{project(other), second}
		}, StatusImpossible, ""},
		"legacy project": {func(_ *ResourceVector, h *Host) {
			h.Report.T3.Projects = []telemetry.T3Project{project("/legacy")}
		}, StatusEligible, "/legacy"},
		"held after resolution": {func(_ *ResourceVector, h *Host) { h.Held = true }, StatusEligible, primary},
		"non-T3 placement":      {func(r *ResourceVector, _ *Host) { r.T3 = nil }, StatusEligible, ""},
		"ambiguous":             {func(r *ResourceVector, _ *Host) { r.T3.CheckoutDir = "none" }, StatusImpossible, ""},
		"repo missing":          {func(r *ResourceVector, _ *Host) { r.T3.Repo = "org/missing" }, StatusImpossible, ""},
		"controller local": {func(r *ResourceVector, h *Host) {
			r.T3.ControllerHost = "worker"
			h.ControllerHost = "worker"
			r.T3.ControllerEnvironmentID = "env"
			h.ControllerT3 = nil
		}, StatusEligible, primary},
		"controller missing":      {func(_ *ResourceVector, h *Host) { h.ControllerT3 = nil }, StatusUnavailable, ""},
		"controller stale":        {func(_ *ResourceVector, h *Host) { h.ControllerFreshness = telemetry.FreshnessStale }, StatusUnavailable, ""},
		"controller sample stale": {func(_ *ResourceVector, h *Host) { h.ControllerT3.SampledAt = now.Add(-time.Minute) }, StatusUnavailable, ""},
		"host sample stale":       {func(_ *ResourceVector, h *Host) { h.Report.T3.SampledAt = now.Add(-time.Minute) }, StatusUnavailable, ""},
		"agent clocks behind": {func(_ *ResourceVector, h *Host) {
			behind := now.Add(-30 * time.Second)
			h.Report.SampledAt, h.Report.T3.SampledAt = behind, behind
			h.ControllerSampledAt, h.ControllerT3.SampledAt = behind, behind
		}, StatusEligible, primary},
		"no T3 environment offline": {func(_ *ResourceVector, h *Host) { h.Config.EnvironmentID, h.Report = "", nil }, StatusImpossible, ""},
		"no T3 environment online":  {func(_ *ResourceVector, h *Host) { h.Config.EnvironmentID, h.Report.T3 = "", nil }, StatusImpossible, ""},
		"retired controller": {func(r *ResourceVector, _ *Host) {
			r.T3.ControllerHost = "worker"
			r.T3.ControllerEnvironmentID = "env"
		}, StatusImpossible, ""},
		"standby catalog": {func(_ *ResourceVector, h *Host) {
			pool := h.Shhwitch.Pools["claudeAgent"]
			pool[2].Models = append([]telemetry.ProviderModel{{ID: "claude-haiku-5", Options: []telemetry.ProviderModelOption{}}}, pool[0].Models...)
		}, StatusEligible, primary},
		"standby catalog mismatch": {func(_ *ResourceVector, h *Host) {
			h.Shhwitch.Pools["claudeAgent"][2].Models = []telemetry.ProviderModel{{ID: "claude-haiku-5"}}
		}, StatusEligible, primary},
		"wrong environment": {func(_ *ResourceVector, h *Host) { h.Report.T3.EnvironmentID = "other" }, StatusImpossible, ""},
		"missing link":      {func(_ *ResourceVector, h *Host) { h.ControllerT3.Links = nil }, StatusImpossible, ""},
		"expired link":      {func(_ *ResourceVector, h *Host) { h.ControllerT3.Links[0].ExpiresAt = now }, StatusImpossible, ""},
		"limited link":      {func(_ *ResourceVector, h *Host) { h.ControllerT3.Links[0].Access = "read-only" }, StatusImpossible, ""},
		"no shhwitch":       {func(_ *ResourceVector, h *Host) { h.Shhwitch = nil }, StatusUnavailable, ""},
		"degraded":          {func(_ *ResourceVector, h *Host) { h.Shhwitch.State = "degraded" }, StatusEligible, primary},
		"disconnected":      {func(_ *ResourceVector, h *Host) { h.Shhwitch.State = "disconnected" }, StatusImpossible, ""},
		"empty accounts":    {func(r *ResourceVector, _ *Host) { r.T3.AccountsByHost = map[string]map[string][]string{"worker": {}} }, StatusImpossible, ""},
		"standby only":      {func(_ *ResourceVector, h *Host) { h.Config.Accounts["claudeAgent"] = []string{"off"} }, StatusImpossible, ""},
		"option mismatch":   {func(r *ResourceVector, _ *Host) { r.T3.Requirements[0].OptionValue = "low" }, StatusImpossible, ""},
		"second model missing": {func(r *ResourceVector, _ *Host) {
			r.T3.Requirements = append(r.T3.Requirements, ModelRequirement{DriverKind: "claudeAgent", Match: "exact", Model: "missing"})
		}, StatusImpossible, ""},
	} {
		t.Run(name, func(t *testing.T) {
			h := idleHost("worker", "linux", 1, 1)
			h.Now = now
			h.Config.EnvironmentID = "env"
			h.Report.SampledAt, h.ControllerSampledAt = now, now
			h.ControllerHost = "controller"
			h.ControllerFreshness = telemetry.FreshnessFresh
			h.ControllerT3 = &telemetry.T3Report{SampledAt: now, EnvironmentID: "ctrl", Links: []telemetry.T3Link{{EnvironmentID: "env", Access: "full-access", ExpiresAt: now.Add(time.Hour)}}}
			h.Report.T3 = &telemetry.T3Report{SampledAt: now, EnvironmentID: "env", Projects: []telemetry.T3Project{project(other), project("/b/projects/repo"), project(primary)}}
			models := []telemetry.ProviderModel{{ID: "claude-opus-5", Options: []telemetry.ProviderModelOption{{ID: "effort", Values: []any{"high"}}}}}
			h.Config.Accounts = map[string][]string{"claudeAgent": {"off", "second", "first"}}
			h.Shhwitch = &telemetry.ShhwitchHostHealth{Pools: map[string][]telemetry.ShhwitchPoolAccount{"claudeAgent": {
				{InstanceID: "first", Installed: true, Enabled: true, Status: "warning", Models: models},
				{InstanceID: "second", Installed: true, Enabled: true, Status: "ready", AuthStatus: "authenticated", Models: models},
				{InstanceID: "off", Enabled: false, Installed: false, Status: "disabled", AuthStatus: ""},
			}}}
			req := ResourceVector{T3: &T3Requirements{ControllerHost: "controller", ControllerEnvironmentID: "ctrl", Repo: "Org/Repo", CheckoutDir: "repo",
				Requirements: []ModelRequirement{{DriverKind: "claudeAgent", Model: "opus", Match: "opus-family", OptionID: "effort", OptionValue: "high"}}}}
			if tc.change != nil {
				tc.change(&req, &h)
			}
			decision := Pick(req, []Host{h})
			if req.T3 == nil {
				if decision.Outcome != OutcomePlaced || decision.T3Target != nil {
					t.Fatalf("non-T3 decision = %+v", decision)
				}
				return
			}
			target, status, reason := ResolveT3Target(req, h)
			if status != tc.status || target.ProjectPath != tc.path || target.ProjectID != idsByPath[tc.path] || status != StatusEligible && reason == "" {
				t.Fatalf("got %s, path %q, ID %q, %q", status, target.ProjectPath, target.ProjectID, reason)
			}
			if status == StatusEligible && !h.Held {
				if decision.Outcome != OutcomePlaced || !reflect.DeepEqual(decision.T3Target, &target) {
					t.Fatalf("placed decision = %+v, want target %+v", decision, target)
				}
			} else if decision.Outcome == OutcomePlaced || decision.T3Target != nil {
				t.Fatalf("unexpected placement or target = %+v", decision)
			}
			if status == StatusEligible {
				var ids []string
				for _, p := range target.ProviderInstances["claudeAgent"] {
					ids = append(ids, p.ProviderInstanceID)
					want := models
					for _, a := range h.Shhwitch.Pools["claudeAgent"] {
						if a.InstanceID == p.ProviderInstanceID && len(a.Models) > 0 {
							want = a.Models
						}
					}
					if !reflect.DeepEqual(p.AdvertisedModels, want) {
						t.Fatalf("models for %s = %v", p.ProviderInstanceID, p.AdvertisedModels)
					}
				}
				want := []string{"second", "first", "off"}
				if name == "standby catalog mismatch" {
					want = want[:2]
				}
				if !slices.Equal(ids, want) {
					t.Fatalf("instances = %v", ids)
				}
			}
		})
	}
}

func TestProviderInstancesEmptyOptions(t *testing.T) {
	pool := []telemetry.ShhwitchPoolAccount{{InstanceID: "a", Enabled: true, Installed: true, Status: "ready"}}
	if err := json.Unmarshal([]byte(`[{"id":"gemini-pro-orchestrator-neon"},{"id":"other","options":null}]`), &pool[0].Models); err != nil {
		t.Fatal(err)
	}
	req := ModelRequirement{DriverKind: "gemini", Model: "gemini-pro-orchestrator-neon", Match: "exact"}
	data, err := json.Marshal(providerInstances("gemini", []string{"a"}, pool, []ModelRequirement{req}))
	if err != nil {
		t.Fatal(err)
	}
	var got []ProviderInstance
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	want := []telemetry.ProviderModel{
		{ID: req.Model, Options: []telemetry.ProviderModelOption{}},
		{ID: "other", Options: []telemetry.ProviderModelOption{}},
	}
	if len(got) != 1 || !reflect.DeepEqual(got[0].AdvertisedModels, want) {
		t.Errorf("expected empty options arrays for both models, got %s", data)
	}
	for _, model := range pool[0].Models {
		if model.Options != nil {
			t.Errorf("pool options for %s changed to %#v", model.ID, model.Options)
		}
	}
}

func TestNamedAccountReasons(t *testing.T) {
	for reason, want := range map[string]bool{
		"email_mismatch": false, "duplicate_instance": false, "not_authenticated": false, "unavailable": false, "missing_provider": false,
		"stale_quota": true, "missing_quota": true, "probe_failed": true, "metered": true, "excluded": true,
	} {
		account := telemetry.ShhwitchPoolAccount{InstanceID: "a", Enabled: true, Installed: true, Status: "ready", Reason: reason, Models: []telemetry.ProviderModel{{ID: "model", Options: []telemetry.ProviderModelOption{{ID: "flag", Values: []any{false}}}}}}
		req := ModelRequirement{DriverKind: "codex", Model: "model", Match: "exact", OptionID: "flag", OptionValue: false}
		got := providerInstances("codex", []string{"a"}, []telemetry.ShhwitchPoolAccount{account}, []ModelRequirement{req})
		if (len(got) > 0) != want {
			t.Errorf("%s: got %v, want runnable=%v", reason, got, want)
		}
	}
}
