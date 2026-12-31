//go:build unix

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ericlitman/fleetinator/internal/agent"
	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func Run(ctx context.Context, args []string, version string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return errors.New("missing command")
	}
	switch args[0] {
	case "version", "--version", "-v":
		_, err := fmt.Fprintln(stdout, version)
		return err
	case "help", "--help", "-h":
		printUsage(stdout)
		return nil
	case "server":
		return runServer(ctx, args[1:], stderr)
	case "agent":
		return runAgent(ctx, args[1:], stderr)
	case "status":
		return runStatus(ctx, args[1:], stdout, stderr)
	case "backup":
		return runBackup(ctx, args[1:], stdout, stderr)
	case "hosts":
		return runHosts(args[1:], stdout, stderr)
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

const (
	hostsFileUsage = "path to hosts.json registry (default ~/.config/fleetinator/hosts.json)"
	dbUsage        = "path to SQLite WAL database (default $XDG_STATE_HOME/fleetinator/fleetinator.db, or ~/.local/state/fleetinator/fleetinator.db)"
)

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `Usage: fleetinator <command> [flags]

Commands:
  server   Run the fleetinator control-plane server
  agent    Run the per-host telemetry agent
  status   Show live fleet status from fleetinator server
  backup   Take and verify a WAL-safe SQLite backup
  hosts    Validate or export the authoritative hosts registry
  version  Print build version`)
}

func defaultConfigPath(name string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve default config path: %w", err)
	}
	return filepath.Join(home, ".config", "fleetinator", name), nil
}

func defaultDBPath() (string, error) {
	if xdg := os.Getenv("XDG_STATE_HOME"); filepath.IsAbs(xdg) {
		return strings.TrimRight(xdg, string(filepath.Separator)) + "/fleetinator/fleetinator.db", nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve default state path: %w", err)
	}
	return filepath.Join(home, ".local", "state", "fleetinator", "fleetinator.db"), nil
}

func flagVisited(fs *flag.FlagSet, name string) bool {
	visited := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			visited = true
		}
	})
	return visited
}

func loadRegistry(fs *flag.FlagSet, path string) (registry.Registry, error) {
	if !flagVisited(fs, "file") {
		var err error
		if path, err = defaultConfigPath("hosts.json"); err != nil {
			return registry.Registry{}, err
		}
	}
	return registry.Load(path)
}

func parseFlags(fs *flag.FlagSet, args []string, usageOut io.Writer) (helped bool, err error) {
	fs.SetOutput(io.Discard)
	err = fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		fs.SetOutput(usageOut)
		fs.Usage()
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("invalid flags for %s", fs.Name())
	}
	if fs.NArg() > 0 {
		return false, fmt.Errorf("unexpected positional arguments (%d)", fs.NArg())
	}
	return false, nil
}

func runServer(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	hostsPath := fs.String("hosts", "", hostsFileUsage)
	tokensPath := fs.String("tokens", "", "path to per-host bearer tokens JSON (mode 0600 in 0700 dir)")
	dbPath := fs.String("db", "", dbUsage)
	listen := fs.String("listen", "127.0.0.1:8325", "HTTP listen address")
	shhwitchURL := fs.String("shhwitch-url", "http://127.0.0.1:8322/health", "shhwitch health URL (empty disables)")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if *tokensPath == "" {
		return errors.New("server requires --tokens <path>")
	}
	var err error
	if !flagVisited(fs, "hosts") {
		if *hostsPath, err = defaultConfigPath("hosts.json"); err != nil {
			return err
		}
	}
	if !flagVisited(fs, "db") {
		if *dbPath, err = defaultDBPath(); err != nil {
			return err
		}
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	st, err := store.Open(ctx, *dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	cache := telemetry.NewCache(nil)
	srv, err := server.New(server.Config{
		HostsPath:  *hostsPath,
		TokensPath: *tokensPath,
	}, st, cache)
	if err != nil {
		return err
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	cache.StartShhwitchPoller(runCtx, nil, *shhwitchURL)

	logger.Info("starting fleetinator server", "listen", *listen, "hosts", *hostsPath, "db", st.Path())
	return srv.RunHTTP(runCtx, *listen)
}

func runAgent(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	defaultHost, _ := os.Hostname()
	defaultHost, _, _ = strings.Cut(defaultHost, ".")
	host := fs.String("host", defaultHost, "short fleet host name")
	serverURL := fs.String("server", "", "fleetinator server base URL")
	tokenFile := fs.String("token-file", "", "path to host bearer token file (mode 0600)")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if *tokenFile == "" {
		return errors.New("agent requires --token-file <path>")
	}
	token, err := auth.ReadTokenFile(*tokenFile)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(stderr, nil))
	ag, err := agent.New(agent.Config{
		Host:      *host,
		ServerURL: *serverURL,
		Token:     token,
		Logger:    logger,
	})
	if err != nil {
		return err
	}
	logger.Info("starting fleetinator agent", "host", *host, "server", auth.RedactURL(*serverURL))
	return ag.Run(ctx)
}

func runStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	serverURL := fs.String("server", "http://127.0.0.1:8325", "fleetinator server base URL")
	tokenFile := fs.String("token-file", "", "path to bearer token file (mode 0600)")
	asJSON := fs.Bool("json", false, "output raw JSON")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if *tokenFile == "" {
		return errors.New("status requires --token-file <path>")
	}
	token, err := auth.ReadTokenFile(*tokenFile)
	if err != nil {
		return err
	}
	endpoint, err := auth.BuildAuthenticatedEndpointURL(*serverURL, "v1", "status")
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New(auth.SanitizeError(err))
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: auth.DisallowRedirects,
	}
	resp, err := client.Do(req)
	if err != nil {
		return errors.New(auth.SanitizeError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if *asJSON {
		_, err = stdout.Write(body)
		return err
	}
	var st server.StatusResponse
	if err := json.Unmarshal(body, &st); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "HOST\tOS\tFRESHNESS\tCPU%\tMEM_AVAIL\tDISK_FREE\tHEAVY\tSHHWITCH")
	for _, h := range st.Hosts {
		cpuStr, memStr, diskStr, heavyStr, shhStr := "-", "-", "-", "-", "-"
		if h.Telemetry != nil {
			if h.Telemetry.CPUUsedPercent != nil {
				cpuStr = fmt.Sprintf("%.1f%%", *h.Telemetry.CPUUsedPercent)
			}
			if h.Telemetry.MemAvailGB != nil && h.Telemetry.MemTotalGB != nil {
				memStr = fmt.Sprintf("%.1f/%.0fG", *h.Telemetry.MemAvailGB, *h.Telemetry.MemTotalGB)
			}
			if len(h.Telemetry.Disks) > 0 {
				diskStr = fmt.Sprintf("%.0fG", h.Telemetry.Disks[0].FreeGB)
			}
			heavyStr = "err"
			if h.Telemetry.HeavySlotError == "" {
				heavyStr = fmt.Sprintf("%d/%d", len(h.Telemetry.HeavySlots), h.Config.HeavyRunSlots)
			}
		}
		if h.Shhwitch != nil {
			shhStr = h.Shhwitch.State
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			h.Config.Host, h.Config.OS, h.Freshness, cpuStr, memStr, diskStr, heavyStr, shhStr)
	}
	return tw.Flush()
}

func runBackup(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	dbPath := fs.String("db", "", dbUsage)
	outPath := fs.String("out", "", "destination backup SQLite file path")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if *outPath == "" {
		return errors.New("backup requires --out <path>")
	}
	if !flagVisited(fs, "db") {
		var err error
		if *dbPath, err = defaultDBPath(); err != nil {
			return err
		}
	}
	st, err := store.OpenExisting(ctx, *dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	if err := st.Backup(ctx, *outPath); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "backup ok: %s\n", *outPath)
	return err
}

func runHosts(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("expected hosts validate or hosts export")
	}
	switch args[0] {
	case "validate":
		fs := flag.NewFlagSet("hosts validate", flag.ContinueOnError)
		path := fs.String("file", "", hostsFileUsage)
		if helped, err := parseFlags(fs, args[1:], stderr); err != nil || helped {
			return err
		}
		reg, err := loadRegistry(fs, *path)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "valid registry v%d with %d hosts: %s\n", reg.Version, len(reg.Hosts), strings.Join(reg.HostNames(), ", "))
		return err
	case "export":
		fs := flag.NewFlagSet("hosts export", flag.ContinueOnError)
		path := fs.String("file", "", hostsFileUsage)
		format := fs.String("format", "", "export format: workflow-hosts or data-retention")
		if helped, err := parseFlags(fs, args[1:], stderr); err != nil || helped {
			return err
		}
		reg, err := loadRegistry(fs, *path)
		if err != nil {
			return err
		}
		var out []byte
		switch *format {
		case "workflow-hosts":
			out, err = reg.ExportWorkflowHosts()
		case "data-retention":
			out, err = reg.ExportDataRetention()
		default:
			return fmt.Errorf("unsupported export format %q (expected workflow-hosts or data-retention)", *format)
		}
		if err != nil {
			return err
		}
		_, err = stdout.Write(out)
		return err
	default:
		return fmt.Errorf("unknown hosts subcommand %q", args[0])
	}
}
