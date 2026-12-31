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
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/ericlitman/fleetinator/internal/agent"
	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/service"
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
		return runStatus(ctx, args[1:], stdout)
	case "backup":
		return runBackup(ctx, args[1:], stdout)
	case "hosts":
		return runHosts(args[1:], stdout)
	case "service":
		return runService(ctx, args[1:])
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `Usage: fleetinator <command> [flags]

Commands:
  server   Run the fleetinator control-plane server
  agent    Run the per-host telemetry and supervision agent
  status   Show live fleet status from fleetinator server
  backup   Take and verify a WAL-safe SQLite backup
  hosts    Validate or export the authoritative hosts registry
  service  Install, uninstall, restart, inspect, or tail local services
  version  Print build version`)
}

func defaultConfigDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config", "fleetinator")
}

func defaultStateDir() string {
	if xdg := os.Getenv("XDG_STATE_HOME"); filepath.IsAbs(xdg) {
		return filepath.Join(xdg, "fleetinator")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "state", "fleetinator")
}

func parseFlags(fs *flag.FlagSet, args []string) (helped bool, err error) {
	err = fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return true, nil
	}
	return false, err
}

func runServer(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	fs.SetOutput(stderr)
	hostsPath := fs.String("hosts", filepath.Join(defaultConfigDir(), "hosts.json"), "path to hosts.json registry")
	tokensPath := fs.String("tokens", "", "path to per-host bearer tokens JSON (mode 0600 in 0700 dir)")
	dbPath := fs.String("db", filepath.Join(defaultStateDir(), "fleetinator.db"), "path to SQLite WAL database")
	listen := fs.String("listen", "127.0.0.1:8325", "HTTP listen address")
	shhwitchURL := fs.String("shhwitch-url", "http://127.0.0.1:8322/health", "shhwitch health URL (empty disables)")
	grace := fs.Duration("grace", server.DefaultGraceWindow, "startup telemetry grace window")
	if helped, err := parseFlags(fs, args); err != nil || helped {
		return err
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	st, err := store.Open(ctx, *dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	cache := telemetry.NewCache(nil)
	srv, err := server.New(server.Config{
		HostsPath:   *hostsPath,
		TokensPath:  *tokensPath,
		ShhwitchURL: *shhwitchURL,
		GraceWindow: grace,
		Logger:      logger,
	}, st, cache)
	if err != nil {
		return err
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	cache.StartShhwitchPoller(runCtx, nil, *shhwitchURL, 5*time.Second)

	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	defer signal.Stop(hupCh)
	go func() {
		for {
			select {
			case <-runCtx.Done():
				return
			case <-hupCh:
				if err := srv.Reload(); err != nil {
					logger.Error("SIGHUP reload failed; keeping previous registry", "err", err)
				}
			}
		}
	}()

	logger.Info("starting fleetinator server", "listen", *listen, "hosts", *hostsPath, "db", *dbPath)
	return srv.RunHTTP(runCtx, *listen)
}

func runAgent(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.SetOutput(stderr)
	defaultHost, _ := os.Hostname()
	defaultHost, _, _ = strings.Cut(defaultHost, ".")
	host := fs.String("host", defaultHost, "short fleet host name")
	serverURL := fs.String("server", "", "fleetinator server base URL")
	tokenFile := fs.String("token-file", "", "path to host bearer token file (mode 0600)")
	listen := fs.String("listen", "127.0.0.1:8326", "local typed agent HTTP listen address (empty disables)")
	interval := fs.Duration("interval", agent.DefaultInterval, "heartbeat interval")
	t3URL := fs.String("t3-url", "http://127.0.0.1:3773", "local T3 Code URL")
	if helped, err := parseFlags(fs, args); err != nil || helped {
		return err
	}

	var token string
	if *tokenFile != "" {
		var err error
		token, err = auth.ReadTokenFile(*tokenFile)
		if err != nil {
			return err
		}
	}
	logger := slog.New(slog.NewTextHandler(stderr, nil))
	ag, err := agent.New(agent.Config{
		Host:       *host,
		ServerURL:  *serverURL,
		Token:      token,
		ListenAddr: *listen,
		Interval:   *interval,
		T3URL:      *t3URL,
		Logger:     logger,
	})
	if err != nil {
		return err
	}
	logger.Info("starting fleetinator agent", "host", *host, "server", auth.RedactURL(*serverURL), "listen", *listen)
	return ag.Run(ctx)
}

func runStatus(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	serverURL := fs.String("server", "http://127.0.0.1:8325", "fleetinator server base URL")
	tokenFile := fs.String("token-file", "", "path to bearer token file (mode 0600)")
	asJSON := fs.Bool("json", false, "output raw JSON")
	if helped, err := parseFlags(fs, args); err != nil || helped {
		return err
	}
	var token string
	if *tokenFile != "" {
		var err error
		token, err = auth.ReadTokenFile(*tokenFile)
		if err != nil {
			return err
		}
		if err := auth.ValidateTokenTransport(*serverURL); err != nil {
			return err
		}
	}
	endpoint, err := auth.BuildEndpointURL(*serverURL, "v1", "status")
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New(auth.SanitizeError(err))
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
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
			cpuStr = fmt.Sprintf("%.1f%%", h.Telemetry.CPUUsedPercent)
			memStr = fmt.Sprintf("%.1f/%.0fG", h.Telemetry.MemAvailGB, h.Telemetry.MemTotalGB)
			if len(h.Telemetry.Disks) > 0 {
				diskStr = fmt.Sprintf("%.0fG", h.Telemetry.Disks[0].FreeGB)
			}
			heavyStr = fmt.Sprintf("%d/%d", len(h.Telemetry.HeavySlotHolders), h.Config.HeavyRunSlots)
		}
		if h.Shhwitch != nil {
			shhStr = h.Shhwitch.State
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			h.Config.Host, h.Config.OS, h.Freshness, cpuStr, memStr, diskStr, heavyStr, shhStr)
	}
	return tw.Flush()
}

func runBackup(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	dbPath := fs.String("db", filepath.Join(defaultStateDir(), "fleetinator.db"), "source SQLite WAL database path")
	outPath := fs.String("out", "", "destination backup SQLite file path")
	verify := fs.Bool("verify", true, "verify integrity and foreign keys on the backup")
	if helped, err := parseFlags(fs, args); err != nil || helped {
		return err
	}
	if *outPath == "" {
		return errors.New("backup requires --out <path>")
	}
	st, err := store.OpenExisting(ctx, *dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	counts, err := st.Backup(ctx, *outPath, *verify)
	if err != nil {
		return err
	}
	if *verify {
		_, err = fmt.Fprintf(stdout, "backup ok: %s (reservations=%d workers=%d assignments=%d)\n",
			*outPath, counts.ActiveReservations, counts.ActiveWorkers, counts.ActiveAssignments)
		return err
	}
	_, err = fmt.Fprintf(stdout, "backup written: %s\n", *outPath)
	return err
}

func runHosts(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("expected hosts validate or hosts export")
	}
	switch args[0] {
	case "validate":
		fs := flag.NewFlagSet("hosts validate", flag.ContinueOnError)
		path := fs.String("file", filepath.Join(defaultConfigDir(), "hosts.json"), "path to hosts.json")
		if helped, err := parseFlags(fs, args[1:]); err != nil || helped {
			return err
		}
		reg, err := registry.Load(*path)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "valid registry v%d with %d hosts: %s\n", reg.Version, len(reg.Hosts), strings.Join(reg.HostNames(), ", "))
		return err
	case "export":
		fs := flag.NewFlagSet("hosts export", flag.ContinueOnError)
		path := fs.String("file", filepath.Join(defaultConfigDir(), "hosts.json"), "path to hosts.json")
		format := fs.String("format", "", "export format: workflow-hosts or data-retention")
		if helped, err := parseFlags(fs, args[1:]); err != nil || helped {
			return err
		}
		reg, err := registry.Load(*path)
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

func runService(ctx context.Context, args []string) error {
	if len(args) < 2 {
		return errors.New("usage: fleetinator service <server|agent> <install|uninstall|restart|status|logs> [-- <exec-args...>]")
	}
	role := service.Role(args[0])
	action := args[1]
	if action == "logs" {
		fs := flag.NewFlagSet("service logs", flag.ContinueOnError)
		lines := fs.Int("lines", 50, "number of lines")
		follow := fs.Bool("follow", false, "follow log output")
		if helped, err := parseFlags(fs, args[2:]); err != nil || helped {
			return err
		}
		return service.Logs(ctx, role, *lines, *follow)
	}
	var execArgs []string
	if len(args) > 2 {
		rest := args[2:]
		if rest[0] == "--" {
			rest = rest[1:]
		}
		execArgs = rest
	}
	return service.Manage(ctx, role, action, execArgs)
}
