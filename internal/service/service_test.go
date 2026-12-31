//go:build unix

package service

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestNormalizeExecArgsAndUnitRendering(t *testing.T) {
	args, err := normalizeExecArgs(RoleServer, []string{"--hosts", "hosts.json", "--tokens", "", "--db=fleet.db"})
	if err != nil {
		t.Fatalf("normalizeExecArgs: %v", err)
	}
	if len(args) != 6 || args[0] != "server" {
		t.Fatalf("expected prepended server subcommand, got %v", args)
	}
	if !filepath.IsAbs(args[2]) {
		t.Fatalf("expected absolutized --hosts path, got %q", args[2])
	}
	if args[4] != "" {
		t.Fatalf("expected empty --tokens value preserved, got %q", args[4])
	}
	if _, val, _ := strings.Cut(args[5], "="); !filepath.IsAbs(val) {
		t.Fatalf("expected absolutized --db path, got %q", args[5])
	}

	if _, err := normalizeExecArgs(RoleAgent, nil); err == nil {
		t.Fatal("expected agent install without --server to be rejected")
	}
	if _, err := normalizeExecArgs(RoleAgent, []string{"--server", ""}); err == nil {
		t.Fatal("expected agent install with empty --server to be rejected")
	}
	agentArgs, err := normalizeExecArgs(RoleAgent, []string{"--server", "https://x11.example.test:8325", "--token-file", ""})
	if err != nil {
		t.Fatalf("agent normalizeExecArgs: %v", err)
	}
	if agentArgs[len(agentArgs)-1] != "" {
		t.Fatalf("expected empty --token-file preserved, got %v", agentArgs)
	}

	serverUnit := renderSystemdUnit(RoleServer, append([]string{"/usr/local/bin/fleetinator"}, args...), "/srv/fleetinator")
	if !strings.Contains(serverUnit, "ExecReload=/bin/kill -HUP $MAINPID") || !strings.Contains(serverUnit, "WorkingDirectory=/srv/fleetinator\n") {
		t.Fatalf("unexpected server systemd unit:\n%s", serverUnit)
	}

	agentUnit := renderSystemdUnit(RoleAgent, []string{"/usr/local/bin/fleetinator", "agent", "--server", "https://x11.example.test:8325"}, "/srv/fleetinator")
	if strings.Contains(agentUnit, "ExecReload=") {
		t.Fatalf("agent systemd unit must not emit ExecReload:\n%s", agentUnit)
	}

	plist, err := renderLaunchdPlist("com.ericlitman.fleetinator.agent", []string{"/usr/local/bin/fleetinator", "agent"}, "/tmp/a.log", "/srv/fleetinator")
	if err != nil {
		t.Fatalf("renderLaunchdPlist: %v", err)
	}
	if !strings.Contains(plist, "/usr/sbin:/sbin") || !strings.Contains(plist, "<key>WorkingDirectory</key><string>/srv/fleetinator</string>") {
		t.Fatalf("unexpected launchd plist:\n%s", plist)
	}
}
