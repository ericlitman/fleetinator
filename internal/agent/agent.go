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
	"net/http"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const ReportInterval = 5 * time.Second

type Config struct {
	Host      string
	ServerURL string
	Token     string
	// SimlockPath overrides the search for the macOS simlock binary.
	SimlockPath string
	HTTPClient  *http.Client
	Logger      *slog.Logger
}

type Agent struct {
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
		collector: &telemetry.Collector{Host: cfg.Host, SimlockPath: cfg.SimlockPath},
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
	return nil
}

func (a *Agent) SendOnce(ctx context.Context) (telemetry.HostReport, error) {
	collectCtx, cancel := context.WithTimeout(ctx, ReportInterval)
	defer cancel()
	rep := a.collector.Collect(collectCtx)
	return rep, a.postReport(ctx, rep)
}

func (a *Agent) Run(ctx context.Context) error {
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
