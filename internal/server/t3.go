package server

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	var req store.BatchRequest
	if !decodeStrictBody(w, r, &req) {
		return
	}
	controller, ok := s.reg.Host(s.reg.Controller)
	if !ok || req.ControllerHost != controller.Host || req.ControllerEnvironmentID != controller.EnvironmentID {
		writeError(w, http.StatusBadRequest, "batch controller does not match the registry")
		return
	}
	items, err := s.store.AssignBatch(r.Context(), req, s.cfg.Now, s.fleet, s.cfg.AgingRate)
	if errors.Is(err, store.ErrInvalidBatch) {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if s.ci != nil {
		s.ci.Wake()
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) controllerChecks(ctx context.Context, report *telemetry.HostReport) ([]telemetry.T3RunCheck, error) {
	controller, ok := s.reg.Host(s.reg.Controller)
	if !ok || controller.Host != report.Host || controller.EnvironmentID == "" {
		return nil, nil
	}
	t := report.T3
	if t != nil && t.EnvironmentID == controller.EnvironmentID && t.Error == "" && len(t.RunProofs) > 0 {
		if err := s.store.ApplyT3RunProofs(ctx, report.Host, t.RunProofs, s.cfg.Now()); err != nil {
			return nil, err
		}
		if slices.ContainsFunc(t.RunProofs, func(p telemetry.T3RunProof) bool { return p.Ended }) {
			s.reconcile(ctx)
		}
	}
	checks, err := s.store.OpenT3RunChecks(ctx)
	return slices.DeleteFunc(checks, func(c telemetry.T3RunCheck) bool { return c.ControllerHost != controller.Host }), err
}
