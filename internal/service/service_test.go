//go:build unix

package service

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestNormalizeExecArgsAndUnitRendering(t *testing.T) {
	args, err := normalizeExecArgs(RoleServer, []string{"--hosts", "hosts.json", "--tokens=tokens.json"})
	if err != nil {
		t.Fatalf("normalizeExecArgs: %v", err)
	}
	if len(args) != 4 || args[0] != "server" {
		t.Fatalf("expected prepended server subcommand, got %v", args)
	}
	if !filepath.IsAbs(args[2]) {
		t.Fatalf("expected absolutized --hosts path, got %q", args[2])
	}
	if _, val, _ := strings.Cut(args[3], "="); !filepath.IsAbs(val) {
		t.Fatalf("expected absolutized --tokens path, got %q", args[3])
	}

	serverUnit := renderSystemdUnit(RoleServer, append([]string{"/usr/local/bin/fleetinator"}, args...), "/srv/fleetinator")
	if !strings.Contains(serverUnit, "ExecReload=/bin/kill -HUP $MAINPID") || !strings.Contains(serverUnit, `WorkingDirectory="/srv/fleetinator"`) {
		t.Fatalf("unexpected server systemd unit:\n%s", serverUnit)
	}

	agentUnit := renderSystemdUnit(RoleAgent, []string{"/usr/local/bin/fleetinator", "agent"}, "/srv/fleetinator")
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
