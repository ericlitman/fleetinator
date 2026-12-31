package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const (
	// OperatorTokenKey is the entry in tokens.json authorized to read fleet-wide status.
	OperatorTokenKey = "operator"

	// MaxTelemetryBodyBytes is the maximum accepted HTTP body size for POST /v1/telemetry/{host}.
	MaxTelemetryBodyBytes = 4 << 20
)

type Config struct {
	HostsPath  string
	TokensPath string
	Now        func() time.Time
}

type Server struct {
	store     *store.Store
	cache     *telemetry.Cache
	startedAt time.Time
	now       func() time.Time
	reg       registry.Registry
	tokens    map[string]string
}

func New(cfg Config, st *store.Store, cache *telemetry.Cache) (*Server, error) {
	if cfg.TokensPath == "" {
		return nil, errors.New("server requires a tokens file")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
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
		store:     st,
		cache:     cache,
		startedAt: cfg.Now(),
		now:       cfg.Now,
		reg:       reg,
		tokens:    tokens,
	}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /v1/status", s.handleStatus)
	mux.HandleFunc("POST /v1/telemetry/{host}", s.handleTelemetry)
	return mux
}

type HealthResponse struct {
	Status            string    `json:"status"`
	StartedAt         time.Time `json:"startedAt"`
	ConfiguredHosts   int       `json:"configuredHosts"`
	FreshHosts        int       `json:"freshHosts"`
	StaleHosts        int       `json:"staleHosts"`
	SilentHosts       int       `json:"silentHosts"`
	MissingHosts      int       `json:"missingHosts"`
	ShhwitchReachable bool      `json:"shhwitchReachable"`
}

type HostStatus struct {
	Config     registry.HostConfig           `json:"config"`
	Freshness  telemetry.Freshness           `json:"freshness"`
	ReceivedAt *time.Time                    `json:"receivedAt,omitempty"`
	Telemetry  *telemetry.HostReport         `json:"telemetry,omitempty"`
	Shhwitch   *telemetry.ShhwitchHostHealth `json:"shhwitch,omitempty"`
}

type StatusResponse struct {
	GeneratedAt time.Time                  `json:"generatedAt"`
	Shhwitch    telemetry.ShhwitchSnapshot `json:"shhwitch"`
	Hosts       []HostStatus               `json:"hosts"`
}

func (s *Server) authorized(r *http.Request, tokenKey string) bool {
	presented, ok := auth.BearerToken(r)
	return ok && auth.ConstantTimeEqual(presented, s.tokens[tokenKey])
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unhealthy", "error": err.Error()})
		return
	}
	resp := HealthResponse{
		Status:            "ok",
		StartedAt:         s.startedAt.UTC(),
		ConfiguredHosts:   len(s.reg.Hosts),
		ShhwitchReachable: s.cache.Shhwitch().Reachable,
	}
	for _, h := range s.reg.Hosts {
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
	if !s.authorized(r, OperatorTokenKey) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	shh := s.cache.Shhwitch()
	hosts := make([]HostStatus, 0, len(s.reg.Hosts))
	for _, cfg := range s.reg.Hosts {
		hs := HostStatus{
			Config:    cfg,
			Freshness: telemetry.FreshnessMissing,
		}
		if rec, fresh := s.cache.Get(cfg.Host); fresh != telemetry.FreshnessMissing {
			rep := rec.Report
			ts := rec.ReceivedAt.UTC()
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
		GeneratedAt: s.now().UTC(),
		Shhwitch:    shh,
		Hosts:       hosts,
	})
}

func (s *Server) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	host := r.PathValue("host")
	if _, known := s.reg.Host(host); !known {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("unknown host %q", host)})
		return
	}
	if !s.authorized(r, host) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxTelemetryBodyBytes)
	var report *telemetry.HostReport
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&report); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "telemetry payload exceeds maximum size"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid telemetry JSON: %v", err)})
		return
	}
	if report == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid telemetry JSON: null payload"})
		return
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "telemetry payload exceeds maximum size"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid telemetry JSON: trailing data"})
		return
	}
	if report.Host != host {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "report host does not match path host"})
		return
	}
	if report.SampledAt.IsZero() {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "report requires sampledAt"})
		return
	}

	s.cache.Put(*report)
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": true, "host": host})
}

func (s *Server) RunHTTP(ctx context.Context, addr string) error {
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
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
