package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/health"
	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scaleset"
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
	ScaleSetsPath string
	WebhookListen string
	HostsPath     string
	TokensPath    string
	// AgingRate is how many priority levels a queued request gains per second of waiting.
	AgingRate float64
	Now       func() time.Time
	Logger    *slog.Logger
}

type Server struct {
	monitor   health.Monitor
	ci        *scaleset.Manager
	webhook   http.Handler
	cfg       Config
	store     *store.Store
	cache     *telemetry.Cache
	startedAt time.Time
	reg       registry.Registry
	tokens    map[string]string
	creating  sync.Map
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
	reg, err := registry.Load(cfg.HostsPath)
	if err != nil {
		return nil, err
	}
	tokens, err := auth.LoadHostTokens(cfg.TokensPath)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, store: st, cache: cache, startedAt: cfg.Now(), reg: reg, tokens: tokens}
	s.monitor = health.Monitor{DB: st, Fleet: s.fleet, Now: cfg.Now, Log: cfg.Logger}
	if cfg.ScaleSetsPath != "" {
		s.ci, err = scaleset.New(cfg.ScaleSetsPath, reg, tokens, st, s.fleet, cfg.AgingRate, cfg.Logger, s.monitor.Reaped)
		if err != nil {
			return nil, err
		}
		s.monitor.Sets = s.ci
	}
	if cfg.WebhookListen != "" {
		host, _, err := net.SplitHostPort(cfg.WebhookListen)
		if s.ci == nil || err != nil || !auth.IsLoopbackHost(host) {
			return nil, errors.New("webhook listener requires scale sets and a loopback IP and port")
		}
		s.webhook, err = s.ci.Webhook()
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.instanceRoutes(mux)
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /v1/status", s.operator(s.handleStatus))
	mux.HandleFunc("POST /v1/telemetry/{host}", s.handleTelemetry)
	mux.HandleFunc("POST /v1/reservations", s.operator(s.handleReserve))
	mux.HandleFunc("GET /v1/reservations/{id}", s.operator(s.handleReservation))
	mux.HandleFunc("POST /v1/reservations/{id}/release", s.operator(s.handleReleaseReservation))
	mux.HandleFunc("POST /v1/assignments/batch", s.operator(s.handleBatch))
	mux.HandleFunc("POST /v1/assignments/{id}/heartbeat", s.operator(s.handleHeartbeat))
	mux.HandleFunc("POST /v1/assignments/{id}/release", s.operator(s.handleRelease))
	mux.HandleFunc("POST /v1/pick", s.operatorOrHost(s.handlePick))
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

	DrainReason        string                      `json:"drainReason,omitempty"`
	Drained            bool                        `json:"drained"`
	UnknownCount       int                         `json:"unknownCount"`
	ActiveReservations int                         `json:"activeReservations"`
	LeasedHeavySlots   int                         `json:"leasedHeavySlots"`
	UnleasedHeavySlots int                         `json:"unleasedHeavySlots"`
	Pressure           *telemetry.PressureSnapshot `json:"pressure,omitempty"`
	Simlock            *telemetry.SimlockStatus    `json:"simlock,omitempty"`
}

type StatusResponse struct {
	Alerts      health.Status              `json:"alerts"`
	CIRunners   []store.CIRunner           `json:"ciRunners,omitempty"`
	GeneratedAt time.Time                  `json:"generatedAt"`
	Shhwitch    telemetry.ShhwitchSnapshot `json:"shhwitch"`
	Hosts       []HostStatus               `json:"hosts"`
}

func (s *Server) authorized(r *http.Request, tokenKey string) bool {
	presented, ok := auth.BearerToken(r)
	return ok && auth.ConstantTimeEqual(presented, s.tokens[tokenKey])
}

func (s *Server) operator(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.authorized(r, OperatorTokenKey) {
			writeUnauthorized(w)
			return
		}
		next(w, r)
	}
}

func (s *Server) operatorOrHost(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		presented, ok := auth.BearerToken(r)
		matched := auth.ConstantTimeEqual(presented, s.tokens[OperatorTokenKey])
		for _, host := range s.reg.Hosts {
			matched = auth.ConstantTimeEqual(presented, s.tokens[host.Host]) || matched
		}
		if !ok || !matched {
			writeUnauthorized(w)
			return
		}
		next(w, r)
	}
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
	occupancy, err := s.store.Occupancy(r.Context())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	shh := s.cache.Shhwitch()
	leases := s.store.WorkflowLeases()
	hosts := make([]HostStatus, 0, len(s.reg.Hosts))
	for _, cfg := range s.reg.Hosts {
		occupied := occupancy[cfg.Host]
		hs := HostStatus{
			Config:             cfg,
			Freshness:          telemetry.FreshnessMissing,
			Drained:            occupied.Drained,
			DrainReason:        occupied.DrainReason,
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
			scorer.AttributeWorkflowHolders(&rep, leases)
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
	var runners []store.CIRunner
	if s.ci != nil {
		runners, err = s.store.CIRunners(r.Context())
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, StatusResponse{
		Alerts:      s.monitor.Status(),
		CIRunners:   runners,
		GeneratedAt: s.cfg.Now().UTC(),
		Shhwitch:    shh,
		Hosts:       hosts,
	})
}

func (s *Server) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	host := r.PathValue("host")
	if _, known := s.reg.Host(host); !known || !s.authorized(r, host) {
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

	previous, _ := s.cache.Get(host)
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
	if report.RunscReady || len(report.Sandboxes) > 0 {
		if err := s.observeSandboxes(r.Context(), *report, previous.ReceivedAt); err != nil {
			s.writeStoreError(w, err)
			return
		}
	}
	if s.ci != nil {
		if err := s.store.ObserveCI(r.Context(), *report, s.cfg.Now()); err != nil {
			s.writeStoreError(w, err)
			return
		}
		s.ci.Wake()
	}
	checks, err := s.controllerChecks(r.Context(), report)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	response := map[string]any{"accepted": true, "host": host}
	if len(checks) > 0 {
		response["runChecks"] = checks
	}
	writeJSON(w, http.StatusAccepted, response)
}

func (s *Server) RunHTTP(ctx context.Context, addr string) error {
	if err := s.store.ReleasePendingInstances(ctx, s.cfg.Now()); err != nil {
		return err
	}
	if s.ci == nil {
		if err := s.store.WithdrawCI(ctx, func(store.CIRunner) bool { return false }, s.cfg.Now()); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	errCh := make(chan error, 2)
	serve := func(addr string, handler http.Handler) {
		srv := &http.Server{
			Addr:              addr,
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		wg.Go(func() {
			err := srv.ListenAndServe()
			if !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		})
		wg.Go(func() {
			<-ctx.Done()
			shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			_ = srv.Shutdown(shutdown)
		})
	}
	if err := s.monitor.Start(ctx, &wg); err != nil {
		return err
	}
	wg.Go(func() { s.reconcileLoop(ctx) })
	serve(addr, s.Handler())
	if s.webhook != nil {
		serve(s.cfg.WebhookListen, s.webhook)
	}
	if s.ci != nil {
		wg.Go(func() { s.ci.Run(ctx) })
	}
	select {
	case <-ctx.Done():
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
