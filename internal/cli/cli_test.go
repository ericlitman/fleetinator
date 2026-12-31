//go:build unix

package cli

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode"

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

func TestOperatorTablesRenderServerData(t *testing.T) {
	responses := map[string]string{
		"/v1/status": `{"hosts":[{"config":{"host":"linux-1","os":"linux","heavyRunSlots":4},"freshness":"fresh",
			"telemetry":{"heavySlots":[1,2]},"pressure":{"level":"\u001b]52;c;aGk=\u0007normal"},"shhwitch":{"state":"up\u009b31m\r\n\tdown"}}]}`,
		"/v1/pick":      `{"outcome":"queued","candidates":[{"host":"linux-1","status":"unavailable","reason":"simlock error: \u001b[31mred\u007f\u202e"}]}`,
		"/v1/decisions": `{"decisions":[{"workloadKind":"ci\u001b[2J","outcome":"queued","reason":"linux-1: \u001b[31mred\u202e\u2028"}]}`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(responses[r.URL.Path]))
	}))
	defer srv.Close()
	tokenFile := filepath.Join(t.TempDir(), "operator.token")
	if err := os.WriteFile(tokenFile, []byte("operator-token"), 0600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	for _, tc := range []struct {
		args  []string
		lines int
		want  []string
	}{
		{[]string{"status"}, 2, []string{"0+2/4", " ]52;c;aGk= normal", "up 31m   down"}},
		{[]string{"pick", "--workload", "ci"}, 4, []string{"simlock error:  [31mred  "}},
		{[]string{"decisions"}, 2, []string{"ci [2J", "linux-1:  [31mred  \n"}},
	} {
		var stdout, stderr bytes.Buffer
		if err := Run(context.Background(), append(tc.args, "--server", srv.URL, "--token-file", tokenFile), "v-test", &stdout, &stderr); err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		out := stdout.String()
		if strings.ContainsFunc(strings.ReplaceAll(out, "\n", ""), func(r rune) bool { return !unicode.IsPrint(r) }) || strings.Count(out, "\n") != tc.lines {
			t.Errorf("%v: expected %d lines of printable text, got %q", tc.args, tc.lines, out)
		}
		for _, want := range tc.want {
			if !strings.Contains(out, want) {
				t.Errorf("%v: expected %q in %q", tc.args, want, out)
			}
		}
	}
}

func TestDecisionsStreamAsTheyArrive(t *testing.T) {
	for name, tc := range map[string]struct {
		args  []string
		first string
		rest  string
		fails bool
	}{
		"table":           {nil, "one", `,{"reason":"two"}]}`, false},
		"json":            {[]string{"--json"}, "one", `,{"reason":"two"}]}`, false},
		"truncated table": {nil, "one", `,{"reason":"two"}`, true},
	} {
		t.Run(name, func(t *testing.T) {
			seen := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, `{"decisions":[{"reason":"one"}`+"\n")
				_ = http.NewResponseController(w).Flush()
				select {
				case <-seen:
				case <-r.Context().Done():
				}
				_, _ = io.WriteString(w, tc.rest)
			}))
			defer srv.Close()
			tokenFile := filepath.Join(t.TempDir(), "operator.token")
			if err := os.WriteFile(tokenFile, []byte("operator-token"), 0600); err != nil {
				t.Fatalf("write token: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			out, stdout := io.Pipe()
			done := make(chan error, 1)
			go func() {
				err := Run(ctx, append([]string{"decisions", "--server", srv.URL, "--token-file", tokenFile}, tc.args...), "v-test", stdout, io.Discard)
				_ = stdout.Close()
				done <- err
			}()
			var got strings.Builder
			lines := bufio.NewScanner(out)
			for lines.Scan() {
				got.WriteString(lines.Text())
				if strings.Contains(lines.Text(), tc.first) {
					close(seen)
				}
			}
			if err := <-done; (err != nil) != tc.fails || !strings.Contains(got.String(), "two") {
				t.Errorf("got %q err=%v, want both decisions and failure=%v", got.String(), err, tc.fails)
			}
		})
	}
}
