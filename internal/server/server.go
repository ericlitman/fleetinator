package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

const (
	// OperatorTokenKey is the entry in tokens.json authorized to read fleet-wide status.
	OperatorTokenKey = "operator"

	// MaxBodyBytes is the maximum accepted HTTP request body size.
	MaxBodyBytes = 4 << 20

	// StartupGraceWindow is how long after a start the server waits for agents and callers before it treats them as silent.
	StartupGraceWindow = 15 * time.Second

	reconcileInterval = 5 * time.Second
)

type Config struct {
	HostsPath  string
	TokensPath string
	// AgingRate is how many priority levels a queued request gains per second of waiting.
	AgingRate float64
	Now       func() time.Time
	Logger    *slog.Logger
}

type liveConfig struct {
	reg    registry.Registry
	tokens map[string]string
}

type Server struct {
	cfg       Config
	store     *store.Store
	cache     *telemetry.Cache
	startedAt time.Time

	mu   sync.RWMutex
	live liveConfig
}

func New(cfg Config, st *store.Store, cache *telemetry.Cache) (*Server, error) {
	if cfg.TokensPath == "" {
		return nil, errors.New("server requires a tokens file")
	}
	if math.IsNaN(cfg.AgingRate) || math.IsInf(cfg.AgingRate, 0) || cfg.AgingRate <= 0 {
		return nil, errors.New("server requires a positive aging rate")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cache == nil {
		cache = telemetry.NewCache(cfg.Now)
	}
	s := &Server{cfg: cfg, store: st, cache: cache, startedAt: cfg.Now()}
	if err := s.Reload(); err != nil {
		return nil, err
	}
	return s, nil
}

// Reload replaces the live registry and tokens with the current files. If either file is invalid, both keep their previous contents.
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
	defer s.mu.Unlock()
	s.live = liveConfig{reg: reg, tokens: tokens}
	return nil
}

func (s *Server) config() liveConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.live
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /v1/status", s.operator(s.handleStatus))
	mux.HandleFunc("POST /v1/telemetry/{host}", s.handleTelemetry)
	mux.HandleFunc("POST /v1/reservations", s.operator(s.handleReserve))
	mux.HandleFunc("GET /v1/reservations/{id}", s.operator(s.handleReservation))
	mux.HandleFunc("POST /v1/assignments/{id}/heartbeat", s.operator(s.handleHeartbeat))
	mux.HandleFunc("POST /v1/assignments/{id}/release", s.operator(s.handleRelease))
	mux.HandleFunc("POST /v1/pick", s.operator(s.handlePick))
	mux.HandleFunc("POST /v1/hosts/{host}/drain", s.operator(s.handleDrain))
	mux.HandleFunc("POST /v1/hosts/{host}/undrain", s.operator(s.handleUndrain))
	mux.HandleFunc("GET /v1/decisions", s.operator(s.handleDecisions))
	mux.HandleFunc("POST /v1/workers/{id}/force-release", s.operator(s.handleForceRelease))
	mux.HandleFunc("POST /v1/workers/{id}/confirm-exit", s.handleConfirmExit)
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

	Drained            bool                        `json:"drained"`
	UnknownCount       int                         `json:"unknownCount"`
	ActiveReservations int                         `json:"activeReservations"`
	LeasedHeavySlots   int                         `json:"leasedHeavySlots"`
	UnleasedHeavySlots int                         `json:"unleasedHeavySlots"`
	Pressure           *telemetry.PressureSnapshot `json:"pressure,omitempty"`
	Simlock            *telemetry.SimlockStatus    `json:"simlock,omitempty"`
}

type StatusResponse struct {
	GeneratedAt time.Time                  `json:"generatedAt"`
	Shhwitch    telemetry.ShhwitchSnapshot `json:"shhwitch"`
	Hosts       []HostStatus               `json:"hosts"`
}

func (c liveConfig) authorized(r *http.Request, tokenKey string) bool {
	presented, ok := auth.BearerToken(r)
	return ok && auth.ConstantTimeEqual(presented, c.tokens[tokenKey])
}

func (s *Server) operator(next func(http.ResponseWriter, *http.Request, liveConfig)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cfg := s.config()
		if !cfg.authorized(r, OperatorTokenKey) {
			writeUnauthorized(w)
			return
		}
		next(w, r, cfg)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unhealthy", "error": err.Error()})
		return
	}
	reg := s.config().reg
	resp := HealthResponse{
		Status:            "ok",
		StartedAt:         s.startedAt.UTC(),
		ConfiguredHosts:   len(reg.Hosts),
		ShhwitchReachable: s.cache.Shhwitch().Reachable,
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

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request, live liveConfig) {
	occupancy, err := s.store.Occupancy(r.Context())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	shh := s.cache.Shhwitch()
	hosts := make([]HostStatus, 0, len(live.reg.Hosts))
	for _, cfg := range live.reg.Hosts {
		occupied := occupancy[cfg.Host]
		hs := HostStatus{
			Config:             cfg,
			Freshness:          telemetry.FreshnessMissing,
			Drained:            occupied.Drained,
			ActiveReservations: len(occupied.Allocations),
		}
		for _, a := range occupied.Allocations {
			if a.Unknown {
				hs.UnknownCount++
			}
		}
		if rec, fresh := s.cache.Get(cfg.Host); fresh != telemetry.FreshnessMissing {
			rep := rec.Report
			ts := rec.ReceivedAt.UTC()
			hs.Freshness = fresh
			hs.ReceivedAt = &ts
			hs.Telemetry = &rep
			hs.LeasedHeavySlots, hs.UnleasedHeavySlots = scorer.HeavyHolders(&rep, occupied.Allocations)
			hs.Pressure, hs.Simlock = rep.Pressure, rep.Simlock
		}
		if shhHost, ok := shh.Hosts[cfg.Host]; ok {
			copyHost := shhHost
			hs.Shhwitch = &copyHost
		}
		hosts = append(hosts, hs)
	}
	writeJSON(w, http.StatusOK, StatusResponse{
		GeneratedAt: s.cfg.Now().UTC(),
		Shhwitch:    shh,
		Hosts:       hosts,
	})
}

func (s *Server) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	host := r.PathValue("host")
	cfg := s.config()
	if _, known := cfg.reg.Host(host); !known || !cfg.authorized(r, host) {
		writeUnauthorized(w)
		return
	}
	var report *telemetry.HostReport
	if !decodeBody(w, r, &report) {
		return
	}
	if report == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid telemetry JSON: null payload"})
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

	if !s.cache.Put(*report) {
		s.cfg.Logger.Warn("ignored telemetry sampled before the cached report", "host", host, "sampledAt", report.SampledAt)
		writeJSON(w, http.StatusAccepted, map[string]any{"accepted": false, "host": host, "stale": true})
		return
	}
	currentBootID := func() string {
		rec, _ := s.cache.Get(host)
		return rec.Report.BootID
	}
	released, err := s.store.ReleasePreBoot(r.Context(), host, currentBootID, s.cfg.Now())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if released > 0 {
		s.cfg.Logger.Warn("released workers from before a host reboot", "host", host, "count", released)
	}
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
	go s.reconcileLoop(ctx)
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

func writeUnauthorized(w http.ResponseWriter) {
	writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
