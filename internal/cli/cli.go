//go:build unix

package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"github.com/ericlitman/fleetinator/internal/agent"
	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/runnerupdate"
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
	case "runner-update":
		fs := flag.NewFlagSet("runner-update", flag.ContinueOnError)
		client := operatorFlags(fs)
		if helped, err := parseFlags(fs, args[1:], stderr); err != nil || helped {
			return err
		}
		return runnerupdate.Run(ctx, client)
	case "drain":
		return runDrain(ctx, args[1:], stdout, stderr)
	case "undrain":
		return runUndrain(ctx, args[1:], stdout, stderr)
	case "pick":
		return runPick(ctx, args[1:], stdout, stderr)
	case "decisions":
		return runDecisions(ctx, args[1:], stdout, stderr)
	case "worker":
		return runWorker(ctx, args[1:], stdout, stderr)
	default:
		if args[0] == "ci-slot" && runCISlot != nil {
			return runCISlot(args[1:])
		}
		printUsage(stderr)
		return errors.New("unknown command")
	}
}

var runCISlot func([]string) error

const hostsFileUsage = "path to hosts.json registry (default ~/.config/fleetinator/hosts.json)"

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `Usage: fleetinator <command> [flags]

Commands:
  server     Run the fleetinator control-plane server
  agent      Run the per-host telemetry agent
  status     Show live fleet status from fleetinator server
  pick       Preview where a workload would be placed
  decisions  Show the placement audit log
  runner-update  Propose and roll out GitHub Actions runner pins
  drain      Stop new placements on a host
  undrain    Allow placements on a drained host
  worker     Force-release a stuck worker slot
  backup     Take and verify a WAL-safe SQLite backup
  hosts      Validate or export the authoritative hosts registry
  version    Print build version`)
	if runCISlot != nil {
		_, _ = fmt.Fprintln(w, "  ci-slot    Run a macOS CI slot under launchd")
	}
}

func defaultConfigPath(name string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve default config path: %w", err)
	}
	return filepath.Join(home, ".config", "fleetinator", name), nil
}

func defaultDBPath() (string, error) {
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
	setsPath := fs.String("scalesets", "", "scale set configuration JSON")
	webhook := fs.String("webhook-listen", "", "loopback address for signed GitHub workflow_job hints")
	agingRate := fs.Float64("aging-rate", 1.0/60, "priority levels a queued request gains per second of waiting")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if *tokensPath == "" {
		return errors.New("server requires --tokens <path>")
	}
	dbPath, err := defaultDBPath()
	if err != nil {
		return err
	}
	if !flagVisited(fs, "hosts") {
		if *hostsPath, err = defaultConfigPath("hosts.json"); err != nil {
			return err
		}
	}

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	cache := telemetry.NewCache(nil)
	srv, err := server.New(server.Config{
		HostsPath:     *hostsPath,
		ScaleSetsPath: *setsPath,
		WebhookListen: *webhook,
		TokensPath:    *tokensPath,
		AgingRate:     *agingRate,
		Logger:        logger,
	}, st, cache)
	if err != nil {
		return err
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	cache.StartShhwitchPoller(runCtx, nil, "http://127.0.0.1:8322/health")

	logger.Info("starting fleetinator server", "listen", "127.0.0.1:8325")
	return srv.RunHTTP(runCtx, "127.0.0.1:8325")
}

func runAgent(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	listen := fs.String("listen", "", "loopback address for Linux or macOS CI supervision")
	defaultHost, _ := os.Hostname()
	defaultHost, _, _ = strings.Cut(defaultHost, ".")
	host := fs.String("host", defaultHost, "short fleet host name")
	serverURL := fs.String("server", "", "fleetinator server base URL")
	tokenFile := fs.String("token-file", "", "path to host bearer token file (mode 0600)")
	simlockPath := fs.String("simlock", "", "path to the simlock binary on macOS (default ~/.local/bin/simlock, then PATH)")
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
		Listen:      *listen,
		Host:        *host,
		ServerURL:   *serverURL,
		Token:       token,
		SimlockPath: *simlockPath,
		Logger:      logger,
	})
	if err != nil {
		return err
	}
	logger.Info("starting fleetinator agent", "server", auth.RedactURL(*serverURL))
	return ag.Run(ctx)
}

func runStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	client := operatorFlags(fs)
	asJSON := fs.Bool("json", false, "output raw JSON")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	body, err := client.get(ctx, nil, "status")
	if err != nil {
		return err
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
	writeRow(tw, "HOST", "OS", "FRESHNESS", "DRAINED", "ACTIVE", "UNKNOWN", "CPU%", "MEM_AVAIL", "DISK_FREE", "HEAVY(LEASED+UNLEASED)", "PRESSURE", "SIMS", "SHHWITCH")
	for _, h := range st.Hosts {
		drainedStr, cpuStr, memStr, diskStr, heavyStr, pressureStr, simStr, shhStr := "-", "-", "-", "-", "-", "-", "-", "-"
		if h.Drained {
			drainedStr = "yes"
		}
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
			if h.LeasedHeavySlots+h.UnleasedHeavySlots == 0 {
				h.UnleasedHeavySlots = len(h.Telemetry.HeavySlots)
			}
			if h.Telemetry.HeavySlotError == "" {
				heavyStr = fmt.Sprintf("%d+%d/%d", h.LeasedHeavySlots, h.UnleasedHeavySlots, h.Config.HeavyRunSlots)
			}
			if h.Pressure != nil {
				pressureStr = cmp.Or(string(h.Pressure.Level), "err")
			}
			if h.Telemetry.SimlockError != "" {
				simStr = "err"
			} else if h.Simlock != nil {
				simStr = fmt.Sprintf("%d/%d", h.Simlock.Running+h.Simlock.Reserved, h.Simlock.MaxRunning)
			}
		}
		if h.Shhwitch != nil {
			shhStr = h.Shhwitch.State
		}
		writeRow(tw, h.Config.Host, h.Config.OS, h.Freshness, drainedStr, h.ActiveReservations, h.UnknownCount,
			cpuStr, memStr, diskStr, heavyStr, pressureStr, simStr, shhStr)
	}
	return tw.Flush()
}

func runBackup(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	outPath := fs.String("out", "", "destination backup SQLite file path")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if *outPath == "" {
		return errors.New("backup requires --out <path>")
	}
	dbPath, err := defaultDBPath()
	if err != nil {
		return err
	}
	st, err := store.OpenExisting(ctx, dbPath)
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
			return errors.New("unsupported export format (expected workflow-hosts or data-retention)")
		}
		if err != nil {
			return err
		}
		_, err = stdout.Write(out)
		return err
	default:
		return errors.New("unknown hosts subcommand")
	}
}
