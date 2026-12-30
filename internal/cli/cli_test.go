//go:build unix

package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIHostsValidateExportAndBackup(t *testing.T) {
	dir := t.TempDir()
	hostsPath := filepath.Join(dir, "hosts.json")
	raw := `{
  "version": 1,
  "controller": "ctrl",
  "controllerUrl": "https://ctrl.example.test:9449",
  "hosts": [
    {
      "host": "linux-1",
      "environmentId": "env-1",
      "alwaysOn": true,
      "weight": 100,
      "os": "linux",
      "singleCore": 2600,
      "multiCore": 15000,
      "totalCpuCores": 16,
      "totalMemGb": 32,
      "capacityUnits": 4,
      "heavyRunSlots": 3
    }
  ]
}`
	if err := os.WriteFile(hostsPath, []byte(raw), 0600); err != nil {
		t.Fatalf("write hosts.json: %v", err)
	}

	var stdout, stderr bytes.Buffer
	if err := Run(context.Background(), []string{"hosts", "validate", "--file", hostsPath}, "v-test", &stdout, &stderr); err != nil {
		t.Fatalf("hosts validate: %v", err)
	}
	if !strings.Contains(stdout.String(), "valid registry v1 with 1 hosts: linux-1") {
		t.Fatalf("unexpected validate output: %q", stdout.String())
	}

	stdout.Reset()
	if err := Run(context.Background(), []string{"hosts", "export", "--file", hostsPath, "--format", "data-retention"}, "v-test", &stdout, &stderr); err != nil {
		t.Fatalf("hosts export: %v", err)
	}
	if !strings.Contains(stdout.String(), `"host":"linux-1"`) {
		t.Fatalf("unexpected export output: %q", stdout.String())
	}

	stdout.Reset()
	dbPath := filepath.Join(dir, "fleet.db")
	backupPath := filepath.Join(dir, "fleet.backup.db")
	if err := Run(context.Background(), []string{"backup", "--db", dbPath, "--out", backupPath, "--verify"}, "v-test", &stdout, &stderr); err != nil {
		t.Fatalf("backup: %v", err)
	}
	if !strings.Contains(stdout.String(), "backup ok:") {
		t.Fatalf("unexpected backup output: %q", stdout.String())
	}
}
