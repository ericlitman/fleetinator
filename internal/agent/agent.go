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
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const DefaultInterval = 5 * time.Second

type Config struct {
	Host       string
	ServerURL  string
	Token      string
	AgentToken string
	ListenAddr string
	Interval   time.Duration
	T3URL      string
	ExtraDisks []string
	HTTPClient *http.Client
	Logger     *slog.Logger
}

type Agent struct {
	cfg       Config
	collector *telemetry.Collector
	client    *http.Client
	log       *slog.Logger

	mu      sync.RWMutex
	workers []telemetry.WorkerHeartbeat
	lastRep *telemetry.HostReport
}

func New(cfg Config) (*Agent, error) {
	if strings.TrimSpace(cfg.Host) == "" {
		return nil, errors.New("agent requires host name")
	}
	if strings.TrimSpace(cfg.ServerURL) == "" {
		return nil, errors.New("agent requires server URL")
	}
	if cfg.Token != "" {
		if err := auth.ValidateTokenTransport(cfg.ServerURL); err != nil {
			return nil, err
		}
	}
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 4 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	a := &Agent{
		cfg:    cfg,
		client: cfg.HTTPClient,
		log:    cfg.Logger,
	}
	a.collector = &telemetry.Collector{
		Host:          cfg.Host,
		ExtraDisks:    cfg.ExtraDisks,
		T3URL:         cfg.T3URL,
		WorkersSource: a.Workers,
	}
	return a, nil
}

func (a *Agent) Workers() []telemetry.WorkerHeartbeat {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := make([]telemetry.WorkerHeartbeat, len(a.workers))
	copy(out, a.workers)
	return out
}

func (a *Agent) SetWorkers(workers []telemetry.WorkerHeartbeat) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.workers = make([]telemetry.WorkerHeartbeat, len(workers))
	copy(a.workers, workers)
}

func (a *Agent) SendOnce(ctx context.Context) (telemetry.HostReport, error) {
	rep := a.collector.Collect(ctx)
	a.mu.Lock()
	repCopy := rep
	a.lastRep = &repCopy
	a.mu.Unlock()

	payload, err := json.Marshal(rep)
	if err != nil {
		return rep, fmt.Errorf("marshal telemetry: %w", err)
	}
	endpoint := strings.TrimRight(a.cfg.ServerURL, "/") + "/v1/telemetry/" + url.PathEscape(a.cfg.Host)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return rep, errors.New(auth.SanitizeError(err))
	}
	req.Header.Set("Content-Type", "application/json")
	if a.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+a.cfg.Token)
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return rep, errors.New(auth.SanitizeError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return rep, fmt.Errorf("telemetry POST %s returned %d: %s", auth.RedactURL(endpoint), resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return rep, nil
}

func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /agent/v1/health", a.requireAuth(a.handleHealth))
	mux.HandleFunc("GET /agent/v1/workers", a.requireAuth(a.handleWorkers))
	return mux
}

func (a *Agent) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		expected := a.cfg.AgentToken
		if expected == "" {
			expected = a.cfg.Token
		}
		if expected != "" {
			presented, ok := auth.BearerToken(r)
			if !ok || !auth.ConstantTimeEqual(presented, expected) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
		}
		next(w, r)
	}
}

func (a *Agent) handleHealth(w http.ResponseWriter, _ *http.Request) {
	a.mu.RLock()
	last := a.lastRep
	workerCount := len(a.workers)
	a.mu.RUnlock()
	resp := map[string]any{
		"status":      "ok",
		"host":        a.cfg.Host,
		"workerCount": workerCount,
	}
	if last != nil {
		resp["bootId"] = last.BootID
		resp["sampledAt"] = last.SampledAt
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *Agent) handleWorkers(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"host":    a.cfg.Host,
		"workers": a.Workers(),
	})
}

func (a *Agent) Run(ctx context.Context) error {
	errCh := make(chan error, 1)
	if a.cfg.ListenAddr != "" {
		httpSrv := &http.Server{
			Addr:              a.cfg.ListenAddr,
			Handler:           a.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		go func() {
			err := httpSrv.ListenAndServe()
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = httpSrv.Shutdown(shutdownCtx)
		}()
	}

	sendTick := func(label string) {
		tickCtx, cancel := context.WithTimeout(ctx, a.cfg.Interval)
		defer cancel()
		if _, err := a.SendOnce(tickCtx); err != nil {
			a.log.Warn(label, "host", a.cfg.Host, "err", err)
		}
	}

	sendTick("initial telemetry push failed")
	ticker := time.NewTicker(a.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errCh:
			return err
		case <-ticker.C:
			sendTick("telemetry push failed")
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
