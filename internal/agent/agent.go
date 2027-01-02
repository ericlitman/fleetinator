//go:build unix

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const ReportInterval = 5 * time.Second

type Config struct {
	Listen    string
	Host      string
	ServerURL string
	Token     string
	// SimlockPath overrides the search for the macOS simlock binary.
	SimlockPath string
	HTTPClient  *http.Client
	Logger      *slog.Logger
}

type Agent struct {
	mu        sync.Mutex
	t3        *telemetry.T3Report
	holders   []telemetry.SlotHolder
	checks    []telemetry.T3RunCheck
	sandboxes func(context.Context, *telemetry.HostReport)
	workers   func(context.Context) []telemetry.WorkerReport
	cfg       Config
	endpoint  string
	collector *telemetry.Collector
	client    *http.Client
	log       *slog.Logger
}

func New(cfg Config) (*Agent, error) {
	if !registry.HostNameRe.MatchString(cfg.Host) {
		return nil, errors.New("agent requires valid host name")
	}
	if strings.TrimSpace(cfg.ServerURL) == "" {
		return nil, errors.New("agent requires server URL")
	}
	if cfg.Token == "" {
		return nil, errors.New("agent requires bearer token")
	}
	endpoint, err := auth.BuildAuthenticatedEndpointURL(cfg.ServerURL, "v1", "telemetry", cfg.Host)
	if err != nil {
		return nil, err
	}
	var client *http.Client
	if cfg.HTTPClient == nil {
		client = &http.Client{
			Timeout:       4 * time.Second,
			CheckRedirect: auth.DisallowRedirects,
		}
	} else {
		copied := *cfg.HTTPClient
		copied.CheckRedirect = auth.DisallowRedirects
		client = &copied
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Agent{
		cfg:       cfg,
		endpoint:  endpoint,
		collector: &telemetry.Collector{Host: cfg.Host, SimlockPath: cfg.SimlockPath, SuperviseCI: cfg.Listen != ""},
		client:    client,
		log:       cfg.Logger,
	}, nil
}

func (a *Agent) postReport(ctx context.Context, rep telemetry.HostReport) error {
	payload, err := json.Marshal(rep)
	if err != nil {
		return fmt.Errorf("marshal telemetry: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.endpoint, bytes.NewReader(payload))
	if err != nil {
		return errors.New(auth.SanitizeError(err))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+a.cfg.Token)
	resp, err := a.client.Do(req)
	if err != nil {
		return errors.New(auth.SanitizeError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("telemetry POST %s returned %d: %s", auth.RedactURL(a.endpoint), resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode == http.StatusAccepted {
		var response struct {
			RunChecks []telemetry.T3RunCheck `json:"runChecks"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&response); err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("decode telemetry response: %w", err)
		}
		a.mu.Lock()
		a.checks = response.RunChecks
		a.mu.Unlock()
	}
	return nil
}

func (a *Agent) observeT3(ctx context.Context) {
	ticker := time.NewTicker(ReportInterval)
	defer ticker.Stop()
	for {
		a.mu.Lock()
		holders, checks := a.holders, a.checks
		a.mu.Unlock()
		sample := telemetry.SampleT3(ctx, holders, checks)
		a.mu.Lock()
		a.t3 = sample
		a.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *Agent) SendOnce(ctx context.Context) (telemetry.HostReport, error) {
	collectCtx, cancel := context.WithTimeout(ctx, ReportInterval)
	defer cancel()
	rep := a.collector.Collect(collectCtx)
	a.mu.Lock()
	rep.AttachT3(a.t3)
	a.holders = rep.HeavySlotHolders
	a.mu.Unlock()
	if a.workers != nil {
		rep.CISupervised = true
		rep.Workers = a.workers(ctx)
	}
	if a.sandboxes != nil {
		a.sandboxes(ctx, &rep)
	}
	return rep, a.postReport(ctx, rep)
}

func (a *Agent) Run(ctx context.Context) error {
	if a.cfg.Listen == "" {
		return a.report(ctx)
	}
	host, _, err := net.SplitHostPort(a.cfg.Listen)
	if err != nil || !auth.IsLoopbackHost(host) {
		return errors.New("agent CI supervision on Linux or macOS requires a loopback IP and port")
	}
	handler, err := a.supervise(ctx)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", a.cfg.Listen)
	if err != nil {
		return err
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.Handle("/", handler)
	a.sandboxRoutes(run, mux)
	srv := http.Server{Handler: mux, ReadHeaderTimeout: ReportInterval, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second}
	go func() {
		_ = a.report(run)
		_ = srv.Close()
	}()
	err = srv.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (a *Agent) report(ctx context.Context) error {
	go a.observeT3(ctx)
	for {
		start := time.Now()
		if _, err := a.SendOnce(ctx); err != nil && ctx.Err() == nil {
			a.log.Warn("telemetry push failed", "host", a.cfg.Host, "err", err)
		}
		wait := ReportInterval - time.Since(start)
		if wait <= 0 {
			if ctx.Err() != nil {
				return nil
			}
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
