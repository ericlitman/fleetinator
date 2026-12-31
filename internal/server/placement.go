package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/ericlitman/fleetinator/internal/registry"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

type ReasonRequest struct {
	Reason string `json:"reason"`
}

type DecisionsResponse struct {
	Decisions []store.DecisionRecord `json:"decisions"`
}

func (s *Server) inStartupGrace() bool {
	return s.cfg.Now().Sub(s.startedAt) < StartupGraceWindow
}

func (s *Server) fleetWith(reg registry.Registry) store.Fleet {
	return func() []scorer.Host {
		inGrace := s.inStartupGrace()
		hosts := make([]scorer.Host, len(reg.Hosts))
		for i, cfg := range reg.Hosts {
			rec, freshness := s.cache.Get(cfg.Host)
			hosts[i] = scorer.Host{Config: cfg, Freshness: freshness, InStartupGrace: inGrace, ReceivedAt: rec.ReceivedAt}
			if freshness != telemetry.FreshnessMissing {
				hosts[i].Report = &rec.Report
			}
		}
		return hosts
	}
}

// Reconcile moves silent work to unknown once the startup grace window has passed, then places pending reservations on the hosts in reg.
func (s *Server) Reconcile(ctx context.Context, reg registry.Registry) error {
	if !s.inStartupGrace() {
		if err := s.store.MarkSilent(ctx, s.cfg.Now(), s.hostLastSeen); err != nil {
			return fmt.Errorf("mark silent work: %w", err)
		}
	}
	return s.store.Dispatch(ctx, s.cfg.Now, s.fleetWith(reg), s.cfg.AgingRate)
}

func (s *Server) hostLastSeen(host string) (time.Time, bool) {
	rec, freshness := s.cache.Get(host)
	return rec.ReceivedAt, freshness == telemetry.FreshnessSilent || freshness == telemetry.FreshnessMissing
}

func (s *Server) reconcile(ctx context.Context, reg registry.Registry) {
	if err := s.Reconcile(ctx, reg); err != nil && ctx.Err() == nil {
		s.cfg.Logger.Error("reconcile failed", "err", err)
	}
}

func (s *Server) reconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcile(ctx, s.config().reg)
		}
	}
}

func (s *Server) handleReserve(w http.ResponseWriter, r *http.Request, cfg liveConfig) {
	var req store.ReservationRequest
	if !decodeStrictBody(w, r, &req) {
		return
	}
	req, err := req.Normalize()
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	res, created, err := s.store.Reserve(r.Context(), req, s.cfg.Now, s.fleetWith(cfg.reg), s.cfg.AgingRate)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, res)
}

func (s *Server) handleReservation(w http.ResponseWriter, r *http.Request, _ liveConfig) {
	res, err := s.store.Reservation(r.Context(), r.PathValue("id"))
	s.writeReservation(w, res, err)
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request, _ liveConfig) {
	res, err := s.store.Heartbeat(r.Context(), r.PathValue("id"), s.cfg.Now())
	s.writeReservation(w, res, err)
}

func (s *Server) handleRelease(w http.ResponseWriter, r *http.Request, cfg liveConfig) {
	res, err := s.store.ReleaseAssignment(r.Context(), r.PathValue("id"), s.cfg.Now())
	s.writeFreed(w, r, cfg, res, err)
}

func (s *Server) handleForceRelease(w http.ResponseWriter, r *http.Request, cfg liveConfig) {
	var body ReasonRequest
	if r.ContentLength != 0 && !decodeStrictBody(w, r, &body) {
		return
	}
	res, err := s.store.ForceRelease(r.Context(), r.PathValue("id"), body.Reason, s.cfg.Now())
	s.writeFreed(w, r, cfg, res, err)
}

func (s *Server) handleConfirmExit(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	host, err := s.store.WorkerHost(r.Context(), id)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		s.writeStoreError(w, err)
		return
	}
	cfg := s.config()
	if err != nil || !cfg.authorized(r, host) {
		writeUnauthorized(w)
		return
	}
	res, err := s.store.ConfirmExit(r.Context(), id, s.cfg.Now())
	s.writeFreed(w, r, cfg, res, err)
}

func (s *Server) handlePick(w http.ResponseWriter, r *http.Request, cfg liveConfig) {
	var req scorer.ResourceVector
	if !decodeStrictBody(w, r, &req) {
		return
	}
	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	decision, err := s.store.Preview(r.Context(), req, s.cfg.Now, s.fleetWith(cfg.reg), s.cfg.AgingRate)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, decision)
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request, cfg liveConfig) {
	var body ReasonRequest
	if r.ContentLength != 0 && !decodeStrictBody(w, r, &body) {
		return
	}
	s.setDrained(w, r, cfg, true, func(host string) error {
		return s.store.Drain(r.Context(), host, body.Reason, s.cfg.Now())
	})
}

func (s *Server) handleUndrain(w http.ResponseWriter, r *http.Request, cfg liveConfig) {
	s.setDrained(w, r, cfg, false, func(host string) error {
		return s.store.Undrain(r.Context(), host)
	})
}

func (s *Server) setDrained(w http.ResponseWriter, r *http.Request, cfg liveConfig, drained bool, apply func(host string) error) {
	host := r.PathValue("host")
	if _, known := cfg.reg.Host(host); !known {
		writeError(w, http.StatusNotFound, "unknown host")
		return
	}
	if err := apply(host); err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !drained {
		s.reconcile(r.Context(), cfg.reg)
	}
	writeJSON(w, http.StatusOK, map[string]any{"host": host, "drained": drained})
}

func (s *Server) handleDecisions(w http.ResponseWriter, r *http.Request, _ liveConfig) {
	q := r.URL.Query()
	filter := store.DecisionFilter{Host: q.Get("host"), WorkloadKind: q.Get("workloadKind")}
	if raw := q.Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit < 1 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		filter.Limit = limit
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	const opening = `{"decisions":[`
	separator := opening
	w.Header().Set("Content-Type", "application/json")
	err := s.store.EachDecision(r.Context(), filter, func(d store.DecisionRecord) error {
		record, err := json.Marshal(d)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, "%s%s", separator, record)
		separator = ","
		return err
	})
	switch {
	case err != nil && separator == opening:
		s.writeStoreError(w, err)
	case err != nil:
		s.cfg.Logger.Error("decisions response aborted", "err", err)
		panic(http.ErrAbortHandler)
	case separator == opening:
		_, _ = fmt.Fprintln(w, opening+"]}")
	default:
		_, _ = fmt.Fprintln(w, "]}")
	}
}

func (s *Server) writeReservation(w http.ResponseWriter, res store.Reservation, err error) {
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) writeFreed(w http.ResponseWriter, r *http.Request, cfg liveConfig, res store.Reservation, err error) {
	if err == nil {
		s.reconcile(r.Context(), cfg.reg)
	}
	s.writeReservation(w, res, err)
}

func (s *Server) writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrConflict):
		writeError(w, http.StatusConflict, err.Error())
	default:
		s.cfg.Logger.Error("store operation failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	return decodeJSON(w, json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBodyBytes)), v)
}

func decodeStrictBody(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	dec.DisallowUnknownFields()
	return decodeJSON(w, dec, v)
}

func decodeJSON(w http.ResponseWriter, dec *json.Decoder, v any) bool {
	err := dec.Decode(v)
	if err == nil {
		if err = dec.Decode(new(any)); err == io.EOF {
			return true
		}
		if err == nil {
			err = errors.New("trailing data")
		}
	}
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds maximum size")
		return false
	}
	writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON: %v", err))
	return false
}
