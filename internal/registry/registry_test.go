package registry

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func sampleJSON() []byte {
	return []byte(`{
  "version": 1,
  "controller": "ctrl",
  "controllerUrl": "https://ctrl.example.test:9449",
  "testHosts": {
    "org/repo": "tester"
  },
  "hosts": [
    {
      "host": "linux-1",
      "environmentId": "env-linux-1",
      "sshTarget": "linux-1",
      "agentUrl": "https://linux-1.example.test:8326",
      "alwaysOn": true,
      "weight": 100,
      "os": "linux",
      "containers": true,
      "capabilities": ["runsc"],
      "singleCore": 2652,
      "multiCore": 15182,
      "totalCpuCores": 16,
      "totalMemGb": 32,
      "capacityUnits": 4,
      "heavyRunSlots": 3,
      "ciSlots": {"ci-linux": 2},
      "accounts": {
        "codex": ["codex_z", "codex_a"],
        "claudeAgent": ["claudeAgent"],
        "antigravity": ["agy_b", "agy_a"]
      },
      "runners": ["t3-server"],
      "roots": ["~/worktrees"],
      "alerts": true
    },
    {
      "host": "mac-1",
      "environmentId": "env-mac-1",
      "alwaysOn": true,
      "weight": 100,
      "os": "darwin",
      "singleCore": 4259,
      "multiCore": 29185,
      "totalCpuCores": 14,
      "totalMemGb": 64,
      "capacityUnits": 3,
      "heavyRunSlots": 3,
      "ciSlots": {"ci-macos": 2},
      "simBootGate": 2,
      "simlock": {"maxRunning": 10, "maxDevices": 14, "warmPool": true}
    }
  ]
}`)
}

func TestParseAndValidate(t *testing.T) {
	reg, err := Parse(sampleJSON())
	if err != nil {
		t.Fatalf("Parse valid registry: %v", err)
	}
	if len(reg.Hosts) != 2 {
		t.Fatalf("expected 2 hosts, got %d", len(reg.Hosts))
	}
	h, ok := reg.Host("mac-1")
	if !ok || h.Simlock == nil || h.Simlock.MaxRunning != 10 {
		t.Fatalf("unexpected mac-1 config: %+v", h)
	}
}

func TestValidateRejectsMissingBenchmarksOnActiveHost(t *testing.T) {
	raw := []byte(`{
  "version": 1,
  "hosts": [
    {
      "host": "bad-linux",
      "alwaysOn": true,
      "weight": 100,
      "os": "linux",
      "totalCpuCores": 16,
      "totalMemGb": 32,
      "capacityUnits": 4,
      "heavyRunSlots": 3
    }
  ]
}`)
	_, err := Parse(raw)
	if err == nil || !strings.Contains(err.Error(), "singleCore") {
		t.Fatalf("expected missing benchmark error, got %v", err)
	}
}

func TestValidateRejectsUnknownFields(t *testing.T) {
	raw := []byte(`{"version":1,"unknownKey":true,"hosts":[]}`)
	if _, err := Parse(raw); err == nil {
		t.Fatal("expected unknown field to fail")
	}
}

func TestValidateRejectsUnsafeAndReservedHostNames(t *testing.T) {
	for _, bad := range []string{"../evil", "host/sub", "host?q=1", "-leading-dash", "operator"} {
		raw := []byte(`{"version":1,"hosts":[{"host":"` + bad + `","os":"linux","weight":10,"singleCore":100,"multiCore":200,"totalCpuCores":4,"totalMemGb":8,"capacityUnits":1,"heavyRunSlots":1}]}`)
		if _, err := Parse(raw); err == nil {
			t.Fatalf("expected host %q to be rejected", bad)
		}
	}
}

func TestValidateSimUser(t *testing.T) {
	for _, tc := range []struct {
		os, simUser string
		ok          bool
	}{
		{"darwin", "", true}, {"darwin", "ericlitman", true}, {"darwin", "unfret", true},
		{"darwin", "other", false}, {"linux", "", true}, {"linux", "unfret", false},
	} {
		raw := []byte(`{"version":1,"hosts":[{"host":"h","weight":0,"os":"` + tc.os + `","simUser":"` + tc.simUser + `"}]}`)
		if _, err := Parse(raw); (err == nil) != tc.ok {
			t.Errorf("os %s simUser %q: expected ok=%v, got %v", tc.os, tc.simUser, tc.ok, err)
		}
	}
}

func TestExportWorkflowHostsAndDataRetention(t *testing.T) {
	reg, err := Parse(sampleJSON())
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	wfBytes, err := reg.ExportWorkflowHosts()
	if err != nil {
		t.Fatalf("ExportWorkflowHosts: %v", err)
	}
	var wf []workflowController
	if err := json.Unmarshal(wfBytes, &wf); err != nil {
		t.Fatalf("unmarshal workflow export: %v", err)
	}
	if len(wf) != 1 || len(wf[0].Fleet) != 2 {
		t.Fatalf("unexpected workflow export: %+v", wf)
	}
	if wf[0].Fleet[1].SSHTarget != "mac-1" {
		t.Fatalf("expected sshTarget default to host name, got %q", wf[0].Fleet[1].SSHTarget)
	}

	drBytes, err := reg.ExportDataRetention()
	if err != nil {
		t.Fatalf("ExportDataRetention: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(drBytes)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSONL lines, got %d", len(lines))
	}
	for i, host := range reg.Hosts {
		var entry dataRetentionHost
		if err := json.Unmarshal([]byte(lines[i]), &entry); err != nil || entry.OS != host.OS {
			t.Errorf("%s data-retention OS = %q, want %q (err %v)", host.Host, entry.OS, host.OS, err)
		}
		for provider, accounts := range host.Accounts {
			if got := wf[0].Fleet[i].Accounts[provider]; !slices.Equal(got, accounts) {
				t.Errorf("%s %s order = %v, want %v", host.Host, provider, got, accounts)
			}
		}
	}
	var row map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &row); err != nil {
		t.Fatalf("unmarshal JSONL line: %v", err)
	}
	if row["host"] != "mac-1" || row["heavyRunSlots"] != float64(3) {
		t.Fatalf("unexpected data-retention row: %+v", row)
	}
}
