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
			_ = runCommand(ctx, "launchctl", "bootout", domain+"/"+label)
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
		argv := append([]string{exe}, execArgs...)
		var body strings.Builder
		if mac {
			logPath := filepath.Join(home, "Library", "Logs", logFile)
			if err := prepareLogFile(logPath); err != nil {
				return err
			}
			fmt.Fprintf(&body, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<plist version=\"1.0\"><dict>\n<key>Label</key><string>%s</string>\n<key>ProgramArguments</key><array>", label)
			for _, arg := range argv {
				if err := writeXMLString(&body, arg); err != nil {
					return err
				}
			}
			body.WriteString("</array>\n<key>EnvironmentVariables</key><dict><key>PATH</key><string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:</string></dict>\n<key>StandardOutPath</key>")
			if err := writeXMLString(&body, logPath); err != nil {
				return err
			}
			body.WriteString("\n<key>StandardErrorPath</key>")
			if err := writeXMLString(&body, logPath); err != nil {
				return err
			}
			body.WriteString("\n<key>RunAtLoad</key><true/>\n<key>KeepAlive</key><true/>\n</dict></plist>\n")
		} else {
			quote := func(s string) string { return strconv.Quote(strings.NewReplacer("%", "%%", "$", "$$").Replace(s)) }
			quoted := make([]string, len(argv))
			for i, a := range argv {
				quoted[i] = quote(a)
			}
			fmt.Fprintf(&body, "[Unit]\nDescription=fleetinator %s\nAfter=network-online.target\n[Service]\nExecStart=%s\nExecReload=/bin/kill -HUP $MAINPID\nRestart=on-failure\nRestartSec=3\n[Install]\nWantedBy=default.target\n", role, strings.Join(quoted, " "))
		}
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
		if err := atomicReplace(path, body.String()); err != nil {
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
