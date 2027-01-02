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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/runnerupdate"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/server"
	"github.com/ericlitman/fleetinator/internal/store"

	"golang.org/x/sys/unix"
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
	body, err := c.open(ctx, method, query, payload, segments...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	return io.ReadAll(body)
}

func (c operatorClient) open(ctx context.Context, method string, query url.Values, payload []byte, segments ...string) (io.ReadCloser, error) {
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
	client := &http.Client{CheckRedirect: auth.DisallowRedirects}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New(auth.SanitizeError(err))
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("server returned %d: %s", resp.StatusCode, sanitizeCell(strings.TrimSpace(string(body))))
}

func sanitizeCell(s string) string {
	return strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) {
			return ' '
		}
		return r
	}, s)
}

func writeRow(w io.Writer, cells ...any) {
	row := make([]string, len(cells))
	for i, cell := range cells {
		row[i] = sanitizeCell(fmt.Sprint(cell))
	}
	_, _ = fmt.Fprintln(w, strings.Join(row, "\t"))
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

func (c operatorClient) Status(ctx context.Context) (server.StatusResponse, error) {
	var status server.StatusResponse
	data, err := c.get(ctx, nil, "status")
	if err == nil {
		err = json.Unmarshal(data, &status)
	}
	return status, err
}

func (c operatorClient) SetDrained(ctx context.Context, host string, drained bool) error {
	action := "undrain"
	if drained {
		action = "drain"
	}
	_, err := c.post(ctx, server.ReasonRequest{Reason: store.RunnerUpdate}, "hosts", host, action)
	return err
}

func runRunnerUpdate(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("runner-update", flag.ContinueOnError)
	client := operatorFlags(fs)
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(cmp.Or(os.Getenv("XDG_RUNTIME_DIR"), os.TempDir()), "fleetinator-runner-update.lock"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("another runner-update holds %s: %w", lock.Name(), err)
	}
	return runnerupdate.Run(ctx, client)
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
	_, err = fmt.Fprintln(stdout, sanitizeCell(fmt.Sprintf("worker %s is %s; %s slot %d on %s is free", id, res.WorkerState, res.SlotKind, res.SlotIndex, res.Host)))
	return err
}

func runPick(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("pick", flag.ContinueOnError)
	client := operatorClient{
		serverURL: fs.String("server", "https://x11.tail062eee.ts.net:8325", "fleetinator server base URL"),
		tokenFile: fs.String("token-file", "", "path to operator or host bearer token file (mode 0600)"),
	}
	asJSON := fs.Bool("json", false, "output raw JSON")
	var req scorer.ResourceVector
	fs.StringVar(&req.WorkloadKind, "workload", "", "workload kind")
	fs.Float64Var(&req.CPUCores, "cpu", 0, "CPU cores the workload needs")
	fs.Float64Var(&req.MemGB, "mem", 0, "memory in GB the workload needs")
	fs.StringVar(&req.SlotKind, "slot-kind", "", "physical worker slot kind")
	fs.StringVar(&req.SimUser, "sim-user", "", "required macOS simulator user")
	fs.StringVar(&req.RetainedHost, "retained-host", "", "pin the workload to this host")
	fs.StringVar(&req.OS, "os", "any", "required OS: any (Linux first), linux or darwin")
	if helped, err := parseFlags(fs, args, stderr); err != nil || helped {
		return err
	}
	if req.WorkloadKind == "" {
		return errors.New("pick requires --workload <kind>")
	}
	if !flagVisited(fs, "server") {
		*client.serverURL = cmp.Or(os.Getenv("FLEETINATOR_SERVER"), *client.serverURL)
	}
	if !flagVisited(fs, "token-file") {
		path, err := defaultConfigPath("operator.token")
		if err != nil {
			return err
		}
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			path = filepath.Join(filepath.Dir(path), "token")
		} else if err != nil {
			return err
		}
		*client.tokenFile = path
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
	writeRow(tw, d.Outcome, d.Host)
	writeRow(tw)
	writeRow(tw, "HOST", "STATUS", "TIER", "SCORE", "REASON")
	for _, c := range d.Candidates {
		writeRow(tw, c.Host, c.Status, c.Tier, fmt.Sprintf("%.2f", c.Score), cmp.Or(c.Reason, "-"))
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
	body, err := client.open(ctx, http.MethodGet, query, nil, "decisions")
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	if *asJSON {
		_, err = io.Copy(stdout, body)
		return err
	}
	return writeDecisions(stdout, body)
}

const decisionRow = "%-20s  %-20s  %-25s  %-16s  %8s  %8s  %-30s  %s\n"

func writeDecisions(w io.Writer, body io.Reader) error {
	if _, err := fmt.Fprintf(w, decisionRow, "TIME", "WORKLOAD", "OUTCOME", "HOST", "PRIORITY", "SCORE", "RESERVATION", "REASON"); err != nil {
		return err
	}
	dec := json.NewDecoder(body)
	if err := expectTokens(dec, json.Delim('{'), "decisions", json.Delim('[')); err != nil {
		return err
	}
	for dec.More() {
		var d store.DecisionRecord
		if err := dec.Decode(&d); err != nil {
			return fmt.Errorf("read decisions: %w", err)
		}
		if _, err := fmt.Fprintf(w, decisionRow, d.CreatedAt.Format(time.RFC3339), sanitizeCell(d.WorkloadKind), sanitizeCell(string(d.Outcome)),
			sanitizeCell(cmp.Or(d.SelectedHost, "-")), fmt.Sprintf("%.2f", d.EffectivePriority), fmt.Sprintf("%.2f", d.Score),
			sanitizeCell(d.ReservationID), sanitizeCell(cmp.Or(d.Reason, "-"))); err != nil {
			return err
		}
	}
	return expectTokens(dec, json.Delim(']'), json.Delim('}'))
}

func expectTokens(dec *json.Decoder, want ...json.Token) error {
	for _, w := range want {
		got, err := dec.Token()
		if err != nil {
			return fmt.Errorf("read decisions: %w", err)
		}
		if got != w {
			return fmt.Errorf("read decisions: expected %v, got %v", w, got)
		}
	}
	return nil
}
