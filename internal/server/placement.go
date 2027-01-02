package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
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

func (s *Server) fleet() []scorer.Host {
	inGrace := s.inStartupGrace()
	now := s.cfg.Now()
	controller, controllerFreshness := s.cache.Get(s.reg.Controller)
	shh := s.cache.Shhwitch()
	leases := s.store.WorkflowLeases()
	hosts := make([]scorer.Host, len(s.reg.Hosts))
	for i, cfg := range s.reg.Hosts {
		rec, freshness := s.cache.Get(cfg.Host)
		hosts[i] = scorer.Host{Config: cfg, Freshness: freshness, InStartupGrace: inGrace, ReceivedAt: rec.ReceivedAt,
			Now: now, ControllerT3: controller.Report.T3, ControllerFreshness: controllerFreshness,
			ControllerSampledAt: controller.Report.SampledAt, ControllerHost: s.reg.Controller}
		if provider, ok := shh.Hosts[cfg.Host]; ok {
			hosts[i].Shhwitch = &provider
		}
		if freshness != telemetry.FreshnessMissing {
			scorer.AttributeWorkflowHolders(&rec.Report, leases)
			hosts[i].Report = &rec.Report
		}
	}
	return hosts
}

// Reconcile moves silent work to unknown once the startup grace window has passed, then places pending reservations.
func (s *Server) Reconcile(ctx context.Context) error {
	if !s.inStartupGrace() {
		if err := s.store.MarkSilent(ctx, s.cfg.Now(), s.hostLastSeen); err != nil {
			return fmt.Errorf("mark silent work: %w", err)
		}
	}
	err := s.store.Dispatch(ctx, s.cfg.Now, s.fleet, s.cfg.AgingRate)
	if err == nil && s.ci != nil {
		s.ci.Wake()
	}
	return err
}

func (s *Server) hostLastSeen(host string) (time.Time, bool) {
	rec, freshness := s.cache.Get(host)
	return rec.ReceivedAt, freshness == telemetry.FreshnessSilent || freshness == telemetry.FreshnessMissing
}

func (s *Server) reconcile(ctx context.Context) {
	if err := s.Reconcile(ctx); err != nil && ctx.Err() == nil {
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
			s.reconcile(ctx)
		}
	}
}

func (s *Server) handleReserve(w http.ResponseWriter, r *http.Request) {
	var req store.ReservationRequest
	if !decodeStrictBody(w, r, &req) {
		return
	}
	if req.T3 != nil {
		writeError(w, http.StatusBadRequest, "t3 requires /v1/assignments/batch")
		return
	}
	req, err := req.Normalize()
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	res, created, err := s.store.Reserve(r.Context(), req, s.cfg.Now, s.fleet, s.cfg.AgingRate)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if s.ci != nil {
		s.ci.Wake()
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, res)
}

func (s *Server) handleReservation(w http.ResponseWriter, r *http.Request) {
	res, err := s.store.Reservation(r.Context(), r.PathValue("id"))
	s.writeReservation(w, res, err)
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	res, err := s.store.Heartbeat(r.Context(), r.PathValue("id"), s.cfg.Now())
	s.writeReservation(w, res, err)
}

func (s *Server) handleRelease(w http.ResponseWriter, r *http.Request) {
	res, err := s.store.ReleaseAssignment(r.Context(), r.PathValue("id"), s.cfg.Now())
	s.writeFreed(w, r, res, err)
}

func (s *Server) handleForceRelease(w http.ResponseWriter, r *http.Request) {
	var body ReasonRequest
	if r.ContentLength != 0 && !decodeStrictBody(w, r, &body) {
		return
	}
	res, err := s.store.ForceRelease(r.Context(), r.PathValue("id"), body.Reason, s.cfg.Now())
	s.writeFreed(w, r, res, err)
}

func (s *Server) handleConfirmExit(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	host, err := s.store.WorkerHost(r.Context(), id)
	unknown := errors.Is(err, store.ErrNotFound)
	if err != nil && !unknown {
		s.writeStoreError(w, err)
		return
	}
	if !slices.ContainsFunc(s.reg.Hosts, func(h registry.HostConfig) bool { return (unknown || h.Host == host) && s.authorized(r, h.Host) }) {
		writeUnauthorized(w)
		return
	}
	if unknown {
		s.writeStoreError(w, err)
		return
	}
	res, err := s.store.ConfirmExit(r.Context(), id, s.cfg.Now())
	s.writeFreed(w, r, res, err)
}

func (s *Server) handlePick(w http.ResponseWriter, r *http.Request) {
	var req scorer.ResourceVector
	if !decodeStrictBody(w, r, &req) {
		return
	}
	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	decision, err := s.store.Preview(r.Context(), req, s.cfg.Now, s.fleet, s.cfg.AgingRate)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, decision)
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request) {
	s.setDrained(w, r, true)
}

func (s *Server) handleUndrain(w http.ResponseWriter, r *http.Request) {
	s.setDrained(w, r, false)
}

func (s *Server) setDrained(w http.ResponseWriter, r *http.Request, drained bool) {
	var body ReasonRequest
	if r.ContentLength != 0 && !decodeStrictBody(w, r, &body) {
		return
	}
	host := r.PathValue("host")
	if _, known := s.reg.Host(host); !known {
		writeError(w, http.StatusNotFound, "unknown host")
		return
	}
	var err error
	if drained {
		err = s.store.Drain(r.Context(), host, body.Reason, s.cfg.Now())
	} else {
		err = s.store.Undrain(r.Context(), host, body.Reason)
		if err == nil && body.Reason != "" {
			var occupancy map[string]store.HostOccupancy
			occupancy, err = s.store.Occupancy(r.Context())
			drained = occupancy[host].Drained
		}
	}
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if drained && s.ci != nil {
		s.ci.Wake()
	}
	if !drained {
		s.reconcile(r.Context())
	}
	writeJSON(w, http.StatusOK, map[string]any{"host": host, "drained": drained})
}

func (s *Server) handleDecisions(w http.ResponseWriter, r *http.Request) {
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

func (s *Server) writeFreed(w http.ResponseWriter, r *http.Request, res store.Reservation, err error) {
	if err == nil {
		s.reconcile(r.Context())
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
