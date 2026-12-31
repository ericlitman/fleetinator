//go:build unix

package cli

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/store"
)

type operatorClient struct {
	serverURL *string
	tokenFile *string
}

func operatorFlags(fs *flag.FlagSet) operatorClient {
	return operatorClient{
		serverURL: fs.String("server", "http://127.0.0.1:8325", "fleetinator server base URL"),
		tokenFile: fs.String("token-file", "", "path to operator bearer token file (mode 0600)"),
	}
}

func (c operatorClient) get(ctx context.Context, query url.Values, segments ...string) ([]byte, error) {
	return c.do(ctx, http.MethodGet, query, nil, segments...)
}

func (c operatorClient) post(ctx context.Context, body any, segments ...string) ([]byte, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}
	return c.do(ctx, http.MethodPost, nil, payload, segments...)
}

func (c operatorClient) do(ctx context.Context, method string, query url.Values, payload []byte, segments ...string) ([]byte, error) {
	if *c.tokenFile == "" {
		return nil, errors.New("--token-file <path> is required")
	}
	token, err := auth.ReadTokenFile(*c.tokenFile)
	if err != nil {
		return nil, err
	}
	endpoint, err := auth.BuildAuthenticatedEndpointURL(*c.serverURL, append([]string{"v1"}, segments...)...)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, errors.New(auth.SanitizeError(err))
	}
	if len(query) > 0 {
		req.URL.RawQuery = query.Encode()
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: auth.DisallowRedirects,
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New(auth.SanitizeError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("server returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func parseWithTarget(fs *flag.FlagSet, target string, args []string, stderr io.Writer) (value string, helped bool, err error) {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		value, args = args[0], args[1:]
	}
	if helped, err = parseFlags(fs, args, stderr); err != nil || helped {
		return "", helped, err
	}
	if value == "" {
		return "", false, fmt.Errorf("%s requires <%s> before its flags", fs.Name(), target)
	}
	return value, false, nil
}

func runDrain(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("drain", flag.ContinueOnError)
	client := operatorFlags(fs)
	reason := fs.String("reason", "", "why the host is drained")
	host, helped, err := parseWithTarget(fs, "host", args, stderr)
	if err != nil || helped {
		return err
	}
	if _, err := client.post(ctx, server.ReasonRequest{Reason: *reason}, "hosts", host, "drain"); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "drained %s\n", host)
	return err
}

func runUndrain(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("undrain", flag.ContinueOnError)
	client := operatorFlags(fs)
	host, helped, err := parseWithTarget(fs, "host", args, stderr)
	if err != nil || helped {
		return err
	}
	if _, err := client.post(ctx, struct{}{}, "hosts", host, "undrain"); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "undrained %s\n", host)
	return err
}

func runWorker(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] != "force-release" {
		return errors.New("expected worker force-release <worker-id>")
	}
	fs := flag.NewFlagSet("worker force-release", flag.ContinueOnError)
	client := operatorFlags(fs)
	reason := fs.String("reason", "", "why the worker is released without host confirmation")
	id, helped, err := parseWithTarget(fs, "worker-id", args[1:], stderr)
	if err != nil || helped {
		return err
	}
	body, err := client.post(ctx, server.ReasonRequest{Reason: *reason}, "workers", id, "force-release")
	if err != nil {
		return err
	}
	var res store.Reservation
	if err := json.Unmarshal(body, &res); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "worker %s is %s; %s slot %d on %s is free\n", id, res.WorkerState, res.SlotKind, res.SlotIndex, res.Host)
	return err
}

func runPick(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("pick", flag.ContinueOnError)
	client := operatorFlags(fs)
	asJSON := fs.Bool("json", false, "output raw JSON")
	var req scorer.ResourceVector
	fs.StringVar(&req.WorkloadKind, "workload", "", "workload kind")
	fs.Float64Var(&req.CPUCores, "cpu", 0, "CPU cores the workload needs")
	fs.Float64Var(&req.MemGB, "mem", 0, "memory in GB the workload needs")
	fs.StringVar(&req.SlotKind, "slot-kind", "", "physical worker slot kind")
	fs.StringVar(&req.SimUser, "sim-user", "", "required macOS simulator user")
	fs.StringVar(&req.RetainedHost, "retained-host", "", "pin the workload to this host")
	fs.BoolVar(&req.PreferLinux, "prefer-linux", false, "prefer always-on Linux hosts")
	fs.BoolVar(&req.AllowMacSpill, "allow-mac-spill", false, "with --prefer-linux, use macOS hosts when no Linux host is eligible")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if req.WorkloadKind == "" {
		return errors.New("pick requires --workload <kind>")
	}
	body, err := client.post(ctx, req, "pick")
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = stdout.Write(body)
		return err
	}
	var d scorer.Decision
	if err := json.Unmarshal(body, &d); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "%s\t%s\n\n", d.Outcome, d.Host)
	_, _ = fmt.Fprintln(tw, "HOST\tSTATUS\tTIER\tSCORE\tREASON")
	for _, c := range d.Candidates {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%.2f\t%s\n", c.Host, c.Status, c.Tier, c.Score, cmp.Or(c.Reason, "-"))
	}
	return tw.Flush()
}

func runDecisions(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("decisions", flag.ContinueOnError)
	client := operatorFlags(fs)
	host := fs.String("host", "", "only decisions that selected this host")
	limit := fs.Int("limit", 0, "only the newest decisions (default all)")
	asJSON := fs.Bool("json", false, "output raw JSON")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	query := url.Values{}
	if *host != "" {
		query.Set("host", *host)
	}
	if flagVisited(fs, "limit") {
		query.Set("limit", strconv.Itoa(*limit))
	}
	body, err := client.get(ctx, query, "decisions")
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = stdout.Write(body)
		return err
	}
	var resp server.DecisionsResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "TIME\tWORKLOAD\tOUTCOME\tHOST\tPRIORITY\tSCORE\tRESERVATION\tREASON")
	for _, d := range resp.Decisions {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%.2f\t%.2f\t%s\t%s\n",
			d.CreatedAt.Format(time.RFC3339), d.WorkloadKind, d.Outcome, cmp.Or(d.SelectedHost, "-"),
			d.EffectivePriority, d.Score, d.ReservationID, cmp.Or(d.Reason, "-"))
	}
	return tw.Flush()
}
