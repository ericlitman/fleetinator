//go:build unix

package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ericlitman/fleetinator/internal/store"
)

func TestCLIHostsValidateExportAndBackup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatalf("chmod: %v", err)
	}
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
	tokensPath := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensPath, []byte(`{"linux-1":"host-token","operator":"operator-token"}`), 0600); err != nil {
		t.Fatalf("write tokens.json: %v", err)
	}

	var stdout, stderr bytes.Buffer
	if err := Run(ctx, []string{"hosts", "validate", "--file", hostsPath}, "v-test", &stdout, &stderr); err != nil {
		t.Fatalf("hosts validate: %v", err)
	}
	if !strings.Contains(stdout.String(), "valid registry v1 with 1 hosts: linux-1") {
		t.Fatalf("unexpected validate output: %q", stdout.String())
	}

	stdout.Reset()
	if err := Run(ctx, []string{"hosts", "export", "--file", hostsPath, "--format", "data-retention"}, "v-test", &stdout, &stderr); err != nil {
		t.Fatalf("hosts export: %v", err)
	}
	if !strings.Contains(stdout.String(), `"host":"linux-1"`) {
		t.Fatalf("unexpected export output: %q", stdout.String())
	}

	stdout.Reset()
	t.Setenv("HOME", dir)
	backupPath := filepath.Join(dir, "fleet.backup.db")
	if err := Run(ctx, []string{"backup", "--out", backupPath}, "v-test", &stdout, &stderr); err == nil {
		t.Fatal("expected backup to reject nonexistent source db")
	}

	st, err := store.Open(ctx, filepath.Join(dir, ".local", "state", "fleetinator", "fleetinator.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	_ = st.Close()

	if err := Run(ctx, []string{"backup", "--out", backupPath}, "v-test", &stdout, &stderr); err != nil {
		t.Fatalf("backup: %v", err)
	}
	if !strings.Contains(stdout.String(), "backup ok:") {
		t.Fatalf("unexpected backup output: %q", stdout.String())
	}

	for _, cmd := range [][]string{
		{"service", "agent", "status"},
		{"--server=https://user:topsecret@example.test"},
		{"hosts", "--server=https://user:topsecret@example.test"},
		{"hosts", "export", "--file", hostsPath, "--format", "https://user:topsecret@example.test"},
		{"server"},
		{"agent", "--server", "https://x11.example.test:8325"},
		{"agent", "foo", "--server", "https://user:topsecret@example.test"},
		{"status"},
		{"status", "--token-file", "operator.token", "extra"},
		{"agent", "---server=https://user:topsecret@example.test"},
		{"status", "---server=https://user:topsecret@example.test"},
		{"status", "--json=https://user:topsecret@example.test"},
		{"agent", "--token-file", "--server=https://user:topsecret@example.test"},
		{"status", "--token-file", "--server=https://user:topsecret@example.test"},
		{"server", "--hosts", hostsPath, "--tokens", "--server=https://user:topsecret@example.test/v1"},
		{"hosts", "validate", "--file", "--server=https://user:topsecret@example.test"},
		{"server", "--tokens", "tokens.json", "--hosts", "--server=https://user:topsecret@example.test"},
		{"server", "--hosts", hostsPath, "--tokens", tokensPath, "--listen", "--shhwitch-url=https://user:topsecret@example.test"},
		{"agent", "--host", "--server=https://user:topsecret@example.test", "--server", "http://127.0.0.1:8325", "--token-file", tokensPath},
		{"backup", "--out", filepath.Join(dir, "unused.db"), "extra"},
		{"backup", "--out", backupPath},
		{"hosts", "validate", "--file", hostsPath, "extra"},
	} {
		stdout.Reset()
		stderr.Reset()
		err := Run(ctx, cmd, "v-test", &stdout, &stderr)
		if err == nil {
			t.Errorf("expected %v to be rejected", cmd)
			continue
		}
		if strings.Contains(err.Error()+stdout.String()+stderr.String(), "topsecret") {
			t.Errorf("expected %v to be rejected without printing credentials, got %v", cmd, err)
		}
	}

	for _, cmd := range [][]string{
		{"server", "--help"},
		{"agent", "--help"},
		{"status", "--help"},
		{"backup", "--help"},
		{"hosts", "validate", "--help"},
	} {
		stdout.Reset()
		stderr.Reset()
		if err := Run(ctx, cmd, "v-test", &stdout, &stderr); err != nil {
			t.Fatalf("help %v returned error: %v", cmd, err)
		}
	}
}

func TestDefaultPathsRequireHome(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Chdir(dir)
	t.Setenv("HOME", "")

	var stdout, stderr bytes.Buffer
	for _, cmd := range [][]string{
		{"hosts", "validate"},
		{"hosts", "export", "--format", "data-retention"},
		{"backup", "--out", filepath.Join(dir, "backup.db")},
		{"server", "--tokens", "tokens.json"},
		{"server", "--tokens", "tokens.json", "--hosts", "hosts.json"},
	} {
		if err := Run(ctx, cmd, "v-test", &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "resolve default") {
			t.Errorf("expected %v to fail to resolve its default path, got %v", cmd, err)
		}
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Errorf("expected nothing created in the working directory, got %v err=%v", entries, err)
	}

	hosts := `{"version":1,"controller":"c","controllerUrl":"https://c.example.test","hosts":[{"host":"h","environmentId":"e","weight":1,"os":"linux","singleCore":1,"multiCore":1,"totalCpuCores":1,"totalMemGb":1,"capacityUnits":1,"heavyRunSlots":1}]}`
	if err := os.WriteFile("hosts.json", []byte(hosts), 0600); err != nil {
		t.Fatalf("write hosts.json: %v", err)
	}
	if err := Run(ctx, []string{"hosts", "validate", "--file", "hosts.json"}, "v-test", &stdout, &stderr); err != nil {
		t.Errorf("hosts validate with an explicit file: %v", err)
	}
}
