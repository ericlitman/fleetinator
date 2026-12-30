package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const DefaultGraceWindow = 15 * time.Second

type Config struct {
	HostsPath   string
	TokensPath  string
	ShhwitchURL string
	GraceWindow time.Duration
	Now         func() time.Time
	Logger      *slog.Logger
}

type Server struct {
	cfg       Config
	store     *store.Store
	cache     *telemetry.Cache
	startedAt time.Time
	now       func() time.Time
	log       *slog.Logger

	mu     sync.RWMutex
	reg    registry.Registry
	tokens map[string]string
}

func New(cfg Config, st *store.Store, cache *telemetry.Cache) (*Server, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.GraceWindow == 0 {
		cfg.GraceWindow = DefaultGraceWindow
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	reg, err := registry.Load(cfg.HostsPath)
	if err != nil {
		return nil, err
	}
	tokens, err := auth.LoadHostTokens(cfg.TokensPath)
	if err != nil {
		return nil, err
	}
	if cache == nil {
		cache = telemetry.NewCache(cfg.Now)
	}
	return &Server{
		cfg:       cfg,
		store:     st,
		cache:     cache,
		startedAt: cfg.Now().UTC(),
		now:       cfg.Now,
		log:       cfg.Logger,
		reg:       reg,
		tokens:    tokens,
	}, nil
}

func (s *Server) Reload() error {
	reg, err := registry.Load(s.cfg.HostsPath)
	if err != nil {
		return err
	}
	tokens, err := auth.LoadHostTokens(s.cfg.TokensPath)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.reg = reg
	s.tokens = tokens
	s.mu.Unlock()
	s.log.Info("reloaded hosts registry", "hosts", len(reg.Hosts))
	return nil
}

func (s *Server) Registry() registry.Registry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.reg
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /v1/status", s.handleStatus)
	mux.HandleFunc("POST /v1/telemetry/{host}", s.handleTelemetry)
	return mux
}

type HealthResponse struct {
	Status            string       `json:"status"`
	StartedAt         time.Time    `json:"startedAt"`
	InGraceWindow     bool         `json:"inGraceWindow"`
	ConfiguredHosts   int          `json:"configuredHosts"`
	FreshHosts        int          `json:"freshHosts"`
	StaleHosts        int          `json:"staleHosts"`
	SilentHosts       int          `json:"silentHosts"`
	MissingHosts      int          `json:"missingHosts"`
	ShhwitchReachable bool         `json:"shhwitchReachable"`
	StoreCounts       store.Counts `json:"storeCounts"`
}

type HostStatus struct {
	Config     registry.HostConfig           `json:"config"`
	Freshness  telemetry.Freshness           `json:"freshness"`
	ReceivedAt *time.Time                    `json:"receivedAt,omitempty"`
	Telemetry  *telemetry.HostReport         `json:"telemetry,omitempty"`
	Shhwitch   *telemetry.ShhwitchHostHealth `json:"shhwitch,omitempty"`
}

type StatusResponse struct {
	GeneratedAt   time.Time                  `json:"generatedAt"`
	InGraceWindow bool                       `json:"inGraceWindow"`
	StoreCounts   store.Counts               `json:"storeCounts"`
	Shhwitch      telemetry.ShhwitchSnapshot `json:"shhwitch"`
	Hosts         []HostStatus               `json:"hosts"`
}

func (s *Server) inGraceWindow(now time.Time) bool {
	return now.Sub(s.startedAt) < s.cfg.GraceWindow
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unhealthy", "error": err.Error()})
		return
	}
	counts, err := s.store.Counts(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"status": "unhealthy", "error": err.Error()})
		return
	}
	now := s.now().UTC()
	reg := s.Registry()
	resp := HealthResponse{
		Status:            "ok",
		StartedAt:         s.startedAt,
		InGraceWindow:     s.inGraceWindow(now),
		ConfiguredHosts:   len(reg.Hosts),
		ShhwitchReachable: s.cache.Shhwitch().Reachable,
		StoreCounts:       counts,
	}
	for _, h := range reg.Hosts {
		_, fresh := s.cache.Get(h.Host)
		switch fresh {
		case telemetry.FreshnessFresh:
			resp.FreshHosts++
		case telemetry.FreshnessStale:
			resp.StaleHosts++
		case telemetry.FreshnessSilent:
			resp.SilentHosts++
		case telemetry.FreshnessMissing:
			resp.MissingHosts++
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	counts, err := s.store.Counts(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	now := s.now().UTC()
	reg := s.Registry()
	shh := s.cache.Shhwitch()
	hosts := make([]HostStatus, 0, len(reg.Hosts))
	for _, cfg := range reg.Hosts {
		hs := HostStatus{
			Config:    cfg,
			Freshness: telemetry.FreshnessMissing,
		}
		if rec, fresh := s.cache.Get(cfg.Host); fresh != telemetry.FreshnessMissing {
			rep := rec.Report
			ts := rec.ReceivedAt
			hs.Freshness = fresh
			hs.ReceivedAt = &ts
			hs.Telemetry = &rep
		}
		if shhHost, ok := shh.Hosts[cfg.Host]; ok {
			copyHost := shhHost
			hs.Shhwitch = &copyHost
		}
		hosts = append(hosts, hs)
	}
	writeJSON(w, http.StatusOK, StatusResponse{
		GeneratedAt:   now,
		InGraceWindow: s.inGraceWindow(now),
		StoreCounts:   counts,
		Shhwitch:      shh,
		Hosts:         hosts,
	})
}

func (s *Server) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	host := r.PathValue("host")
	s.mu.RLock()
	_, known := s.reg.Host(host)
	expectedToken := s.tokens[host]
	enforceAuth := len(s.tokens) > 0
	s.mu.RUnlock()

	if !known {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("unknown host %q", host)})
		return
	}
	if enforceAuth {
		presented, ok := auth.BearerToken(r)
		if !ok || !auth.ConstantTimeEqual(presented, expectedToken) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
	}

	var report telemetry.HostReport
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	if err := dec.Decode(&report); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid telemetry JSON: %v", err)})
		return
	}
	if report.Host == "" {
		report.Host = host
	}
	if report.Host != host {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "report host does not match path host"})
		return
	}
	if report.SampledAt.IsZero() {
		report.SampledAt = s.now().UTC()
	}
	s.cache.Put(report)
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": true, "host": host})
}

func (s *Server) RunHTTP(ctx context.Context, addr string) error {
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		err := httpSrv.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		return err
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
