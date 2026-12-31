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
	ListenAddr string
	Interval   time.Duration
	T3URL      string
	ExtraDisks []string
	HTTPClient *http.Client
	Logger     *slog.Logger
}

type Agent struct {
	cfg       Config
	endpoint  string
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
		return nil, errors.New("agent interval must be > 0")
	}
	endpoint, err := auth.BuildEndpointURL(cfg.ServerURL, "v1", "telemetry", cfg.Host)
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
	a := &Agent{
		cfg:      cfg,
		endpoint: endpoint,
		client:   client,
		log:      cfg.Logger,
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

func (a *Agent) collectAndRecord(ctx context.Context) telemetry.HostReport {
	rep := a.collector.Collect(ctx)
	a.mu.Lock()
	repCopy := rep
	a.lastRep = &repCopy
	a.mu.Unlock()
	return rep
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
	if a.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+a.cfg.Token)
	}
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
	rep := a.collectAndRecord(ctx)
	return rep, a.postReport(ctx, rep)
}

func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /agent/v1/health", a.requireAuth(a.handleHealth))
	mux.HandleFunc("GET /agent/v1/workers", a.requireAuth(a.handleWorkers))
	return mux
}

func (a *Agent) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.cfg.Token != "" {
			presented, ok := auth.BearerToken(r)
			if !ok || !auth.ConstantTimeEqual(presented, a.cfg.Token) {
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
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	errCh := make(chan error, 1)
	var httpSrv *http.Server
	if a.cfg.ListenAddr != "" {
		httpSrv = &http.Server{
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
	}

	latestCh := make(chan telemetry.HostReport, 1)
	enqueueLatest := func(rep telemetry.HostReport) {
		for {
			select {
			case latestCh <- rep:
				return
			default:
				select {
				case <-latestCh:
				default:
				}
			}
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		first := true
		for {
			select {
			case <-runCtx.Done():
				return
			case rep := <-latestCh:
				if err := a.postReport(runCtx, rep); err != nil && runCtx.Err() == nil {
					label := "telemetry push failed"
					if first {
						label = "initial telemetry push failed"
					}
					a.log.Warn(label, "host", a.cfg.Host, "err", err)
				}
				first = false
			}
		}
	}()

	go func() {
		defer wg.Done()
		enqueueLatest(a.collectAndRecord(runCtx))
		ticker := time.NewTicker(a.cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				enqueueLatest(a.collectAndRecord(runCtx))
			}
		}
	}()

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-errCh:
		runErr = err
	}

	cancelRun()
	if httpSrv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = httpSrv.Shutdown(shutdownCtx)
		cancel()
	}
	wg.Wait()
	return runErr
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
