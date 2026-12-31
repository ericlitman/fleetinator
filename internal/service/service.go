//go:build unix

package service

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

type Role string

const (
	RoleServer Role = "server"
	RoleAgent  Role = "agent"
)

func unitNames(role Role) (launchdLabel, systemdUnit, logFile string, err error) {
	switch role {
	case RoleServer:
		return "com.ericlitman.fleetinator.server", "fleetinator-server.service", "fleetinator-server.log", nil
	case RoleAgent:
		return "com.ericlitman.fleetinator.agent", "fleetinator-agent.service", "fleetinator-agent.log", nil
	default:
		return "", "", "", fmt.Errorf("unknown service role %q (expected server or agent)", role)
	}
}

func executable() (string, error) {
	path, err := exec.LookPath(os.Args[0])
	if err != nil {
		return "", err
	}
	return filepath.Abs(path)
}

func runCommand(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

func writeXMLString(b *strings.Builder, s string) error {
	b.WriteString("<string>")
	if err := xml.EscapeText(b, []byte(s)); err != nil {
		return err
	}
	b.WriteString("</string>")
	return nil
}

func prepareLogFile(logPath string) error {
	if err := os.MkdirAll(filepath.Dir(logPath), 0755); err != nil {
		return err
	}
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return fmt.Errorf("%s: expected regular log file", logPath)
	}
	if info.Mode().Perm() != 0600 {
		if err := f.Chmod(0600); err != nil {
			_ = f.Close()
			return err
		}
	}
	return f.Close()
}

func bootout(ctx context.Context, target string) error {
	out, err := exec.CommandContext(ctx, "launchctl", "bootout", target).CombinedOutput()
	if err == nil {
		return nil
	}
	var exitErr *exec.ExitError
	text := string(out)
	if (errors.As(err, &exitErr) && exitErr.ExitCode() == 3) || strings.Contains(text, "Could not find service") || strings.Contains(text, "No such process") {
		return nil
	}
	return fmt.Errorf("launchctl bootout: %s: %w", strings.TrimSpace(text), err)
}

func normalizeExecArgs(role Role, execArgs []string) ([]string, error) {
	args := make([]string, 0, len(execArgs)+1)
	if len(execArgs) == 0 || execArgs[0] != string(role) {
		args = append(args, string(role))
	}
	args = append(args, execArgs...)

	pathFlags := map[string]bool{
		"--hosts":      true,
		"--tokens":     true,
		"--db":         true,
		"--token-file": true,
		"-hosts":       true,
		"-tokens":      true,
		"-db":          true,
		"-token-file":  true,
	}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if pathFlags[arg] && i+1 < len(args) {
			if args[i+1] != "" {
				abs, err := filepath.Abs(args[i+1])
				if err != nil {
					return nil, err
				}
				args[i+1] = abs
			}
			i++
			continue
		}
		if flagName, val, ok := strings.Cut(arg, "="); ok && pathFlags[flagName] && val != "" {
			abs, err := filepath.Abs(val)
			if err != nil {
				return nil, err
			}
			args[i] = flagName + "=" + abs
		}
	}
	if role == RoleAgent && !hasNonEmptyFlag(args[1:], "--server", "-server") {
		return nil, errors.New("agent service install requires --server <url>")
	}
	return args, nil
}

func hasNonEmptyFlag(args []string, names ...string) bool {
	found := false
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			break
		}
		for _, name := range names {
			if args[i] == name {
				found = i+1 < len(args) && strings.TrimSpace(args[i+1]) != ""
				i++
				break
			}
			if val, ok := strings.CutPrefix(args[i], name+"="); ok {
				found = strings.TrimSpace(val) != ""
				break
			}
		}
	}
	return found
}

func renderSystemdUnit(role Role, argv []string, workDir string) string {
	quote := func(s string) string { return strconv.Quote(strings.NewReplacer("%", "%%", "$", "$$").Replace(s)) }
	quoted := make([]string, len(argv))
	for i, a := range argv {
		quoted[i] = quote(a)
	}
	var body strings.Builder
	fmt.Fprintf(&body, "[Unit]\nDescription=fleetinator %s\nAfter=network-online.target\n[Service]\n", role)
	if workDir != "" {
		fmt.Fprintf(&body, "WorkingDirectory=%s\n", strings.ReplaceAll(workDir, "%", "%%"))
	}
	fmt.Fprintf(&body, "ExecStart=%s\n", strings.Join(quoted, " "))
	if role == RoleServer {
		body.WriteString("ExecReload=/bin/kill -HUP $MAINPID\n")
	}
	body.WriteString("Restart=on-failure\nRestartSec=3\n[Install]\nWantedBy=default.target\n")
	return body.String()
}

func renderLaunchdPlist(label string, argv []string, logPath, workDir string) (string, error) {
	var body strings.Builder
	fmt.Fprintf(&body, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<plist version=\"1.0\"><dict>\n<key>Label</key><string>%s</string>\n<key>ProgramArguments</key><array>", label)
	for _, arg := range argv {
		if err := writeXMLString(&body, arg); err != nil {
			return "", err
		}
	}
	body.WriteString("</array>\n")
	if workDir != "" {
		body.WriteString("<key>WorkingDirectory</key>")
		if err := writeXMLString(&body, workDir); err != nil {
			return "", err
		}
		body.WriteString("\n")
	}
	body.WriteString("<key>EnvironmentVariables</key><dict><key>PATH</key><string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string></dict>\n<key>StandardOutPath</key>")
	if err := writeXMLString(&body, logPath); err != nil {
		return "", err
	}
	body.WriteString("\n<key>StandardErrorPath</key>")
	if err := writeXMLString(&body, logPath); err != nil {
		return "", err
	}
	body.WriteString("\n<key>RunAtLoad</key><true/>\n<key>KeepAlive</key><true/>\n</dict></plist>\n")
	return body.String(), nil
}

func Manage(ctx context.Context, role Role, action string, execArgs []string) error {
	label, unit, logFile, err := unitNames(role)
	if err != nil {
		return err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	domain := "gui/" + strconv.Itoa(os.Getuid())
	mac := runtime.GOOS == "darwin"
	cfgDir, err := os.UserConfigDir()
	if err != nil {
		return err
	}
	path := filepath.Join(cfgDir, "systemd", "user", unit)
	if mac {
		path = filepath.Join(home, "Library", "LaunchAgents", label+".plist")
	} else if runtime.GOOS != "linux" {
		return errors.New("service requires Linux or macOS")
	}

	switch action {
	case "status":
		if mac {
			return runCommand(ctx, "launchctl", "print", domain+"/"+label)
		}
		return runCommand(ctx, "systemctl", "--user", "status", unit)
	case "restart":
		if mac {
			return runCommand(ctx, "launchctl", "kickstart", "-k", domain+"/"+label)
		}
		return runCommand(ctx, "systemctl", "--user", "restart", unit)
	case "uninstall":
		if mac {
			if err := bootout(ctx, domain+"/"+label); err != nil {
				return err
			}
		} else if err := runCommand(ctx, "systemctl", "--user", "disable", "--now", unit); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if mac {
			return nil
		}
		return runCommand(ctx, "systemctl", "--user", "daemon-reload")
	case "install":
		exe, err := executable()
		if err != nil {
			return err
		}
		normalizedArgs, err := normalizeExecArgs(role, execArgs)
		if err != nil {
			return err
		}
		argv := append([]string{exe}, normalizedArgs...)
		workDir, err := os.Getwd()
		if err != nil {
			workDir = home
		}
		var body string
		if mac {
			logPath := filepath.Join(home, "Library", "Logs", logFile)
			if err := prepareLogFile(logPath); err != nil {
				return err
			}
			body, err = renderLaunchdPlist(label, argv, logPath, workDir)
			if err != nil {
				return err
			}
		} else {
			body = renderSystemdUnit(role, argv, workDir)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
		if err := atomicReplace(path, body); err != nil {
			return err
		}
		if mac {
			if err := bootout(ctx, domain+"/"+label); err != nil {
				return err
			}
			return runCommand(ctx, "launchctl", "bootstrap", domain, path)
		}
		if err := runCommand(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
		if err := runCommand(ctx, "systemctl", "--user", "enable", unit); err != nil {
			return err
		}
		return runCommand(ctx, "systemctl", "--user", "restart", unit)
	default:
		return errors.New("expected service install, uninstall, restart, or status")
	}
}

func Logs(ctx context.Context, role Role, lines int, follow bool) error {
	_, unit, logFile, err := unitNames(role)
	if err != nil {
		return err
	}
	if lines < 0 {
		return errors.New("lines must be >= 0")
	}
	switch runtime.GOOS {
	case "linux":
		args := []string{"--user", "-u", unit, "--no-pager", "-n", strconv.Itoa(lines)}
		if follow {
			args = append(args, "-f")
		}
		return runCommand(ctx, "journalctl", args...)
	case "darwin":
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		logPath := filepath.Join(home, "Library", "Logs", logFile)
		args := []string{"-n", strconv.Itoa(lines)}
		if follow {
			args = append(args, "-f")
		}
		args = append(args, logPath)
		return runCommand(ctx, "tail", args...)
	default:
		return errors.New("service requires Linux or macOS")
	}
}

func atomicReplace(path, body string) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	_, err = f.WriteString(body)
	if err = errors.Join(err, f.Sync(), f.Close()); err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}
