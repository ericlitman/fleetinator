package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/sandbox"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/store"
	"github.com/ericlitman/fleetinator/internal/telemetry"
	"github.com/google/uuid"
)

var sandboxClient = http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone(), CheckRedirect: auth.DisallowRedirects}

func (s *Server) instanceRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/instances", s.operator(s.createInstance))
	mux.HandleFunc("GET /v1/instances", s.operator(s.listInstances))
	mux.HandleFunc("GET /v1/instances/{id}", s.operator(s.instance))
	mux.HandleFunc("DELETE /v1/instances/{id}", s.operator(s.instance))
	mux.HandleFunc("PATCH /v1/instances/{id}", s.operator(s.instance))
	mux.HandleFunc("POST /v1/instances/{id}/exec", s.operator(s.instance))
	mux.HandleFunc("/v1/instances/{id}/preview/{rest...}", func(w http.ResponseWriter, r *http.Request) {
		if !s.previewAuthorized(r) {
			writeUnauthorized(w)
			return
		}
		s.instance(w, r)
	})
}

func (s *Server) previewAuthorized(r *http.Request) bool {
	return s.authorized(r, OperatorTokenKey) || auth.ConstantTimeEqual(r.Header.Get("X-Agent37-Key"), s.tokens[OperatorTokenKey])
}

func (s *Server) sandboxURL(host string, segments ...string) (string, error) {
	h, ok := s.reg.Host(host)
	if !ok || s.tokens[host] == "" || strings.Contains(h.AgentURL, "?") {
		return "", errors.New("missing sandbox agent")
	}
	return auth.BuildAuthenticatedEndpointURL(h.AgentURL, append([]string{"agent", "v1", "sandboxes"}, segments...)...)
}

func (s *Server) callSandbox(ctx context.Context, host, method string, body io.Reader, path ...string) (*http.Response, error) {
	endpoint, err := s.sandboxURL(host, path...)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.tokens[host])
	req.Header.Set("Content-Type", "application/json")
	return sandboxClient.Do(req)
}

func (s *Server) deleteSandbox(ctx context.Context, host, id string) error {
	if !sandbox.ID.MatchString(id) {
		return errors.New("invalid sandbox ID")
	}
	resp, err := s.callSandbox(ctx, host, http.MethodDelete, nil, id)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("agent delete returned %d", resp.StatusCode)
	}
	return nil
}

func (s *Server) observeSandboxes(ctx context.Context, report telemetry.HostReport) error {
	orphans, err := s.store.ObserveSandboxes(ctx, report, s.cfg.Now())
	if err != nil {
		return err
	}
	for _, id := range orphans {
		if err := s.deleteSandbox(ctx, report.Host, id); err != nil {
			s.cfg.Logger.Warn("cannot remove orphan sandbox", "host", report.Host, "id", id, "err", auth.SanitizeError(err))
		}
	}
	return nil
}

func overflow(w http.ResponseWriter, reason string) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "overflow", "target": "agent37", "reason": reason})
}

func (s *Server) createInstance(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Template  string `json:"template"`
		AutoSleep bool   `json:"auto_sleep"`
		Resources struct {
			CPU    float64 `json:"cpu"`
			Memory float64 `json:"memory"`
			Disk   int     `json:"disk"`
		} `json:"resources"`
		Metadata map[string]json.RawMessage `json:"metadata"`
		Network  sandbox.Policy             `json:"network"`
	}
	if !decodeStrictBody(w, r, &body) {
		return
	}
	size := body.Resources
	var owner string
	if !sandbox.Template.MatchString(body.Template) || size.CPU <= 0 || size.Memory <= 0 || size.Disk <= 0 || len(body.Network.Allow) > 0 ||
		json.Unmarshal(body.Metadata["owner_run_id"], &owner) != nil || owner == "" {
		writeError(w, http.StatusBadRequest, "expected a versioned Unfret template, positive resources, owner_run_id and deny-all network")
		return
	}
	req, err := (store.ReservationRequest{
		IdempotencyKey: fmt.Sprintf("unfret-linux:%s:%d:%s", owner, size.Disk, uuid.NewString()),
		BasePriority:   1, Lifecycle: store.LifecycleWorkerBacked,
		Template: body.Template, Metadata: body.Metadata, DiskGB: size.Disk,
		ResourceVector: scorer.ResourceVector{WorkloadKind: "unfret-linux", SlotKind: "unfret-linux", OS: "linux",
			RequiredCapabilities: []string{"containers", "runsc"}, CPUCores: size.CPU, MemGB: size.Memory, Overflow: scorer.OverflowCloud},
	}).Normalize()
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	ctx := r.Context()
	res, _, err := s.store.Reserve(ctx, req, s.cfg.Now, s.fleet, s.cfg.AgingRate)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if s.ci != nil {
		s.ci.Wake()
	}
	id := res.ID
	keep := false
	defer func() {
		if !keep {
			cleanup := context.WithoutCancel(ctx)
			if err := s.store.CancelInstance(cleanup, id, s.cfg.Now()); err != nil {
				s.cfg.Logger.Error("cannot release sandbox reservation", "id", id, "err", err)
			}
			s.reconcile(cleanup)
		}
	}()
	for res.State == store.StatePending {
		select {
		case <-ctx.Done():
			return
		case <-time.After(reconcileInterval):
			res, err = s.store.Reservation(ctx, id)
			if err != nil {
				s.writeStoreError(w, err)
				return
			}
		}
	}
	if res.Outcome != scorer.OutcomePlaced || res.State != store.StateGranted {
		keep = res.State == store.StateOverflowed
		overflow(w, res.Reason)
		return
	}
	rec, _ := s.cache.Get(res.Host)
	box := sandbox.Create{
		SandboxReport: telemetry.SandboxReport{ID: strings.ReplaceAll(id, "_", "-"), WorkerIdentity: telemetry.WorkerIdentity{
			Host: res.Host, WorkerID: res.WorkerID, LeaseID: res.LeaseID, SlotIndex: res.SlotIndex, BootID: rec.Report.BootID}},
		Template: req.Template, CPU: size.CPU, Memory: size.Memory, DiskGB: size.Disk,
	}
	data, err := json.Marshal(box)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	resp, err := s.callSandbox(ctx, res.Host, http.MethodPost, bytes.NewReader(data))
	if err == nil {
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
			keep = true
			writeJSON(w, http.StatusCreated, map[string]any{"id": box.ID, "status": "running", "metadata": body.Metadata})
			return
		}
	}
	overflow(w, "sandbox launch failed on "+res.Host)
}

func (s *Server) listInstances(w http.ResponseWriter, r *http.Request) {
	instances, err := s.store.Instances(r.Context(), "")
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": instances})
}

func (s *Server) instance(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	boxes, err := s.store.Instances(r.Context(), id)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if len(boxes) == 0 {
		writeError(w, http.StatusNotFound, "unknown instance")
		return
	}
	box := boxes[0]
	if strings.HasSuffix(r.Pattern, "/preview/{rest...}") {
		s.preview(w, r, box)
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		writeJSON(w, http.StatusOK, box)
	case http.MethodDelete:
		if err := s.destroyInstance(r.Context(), box); err != nil {
			writeError(w, http.StatusBadGateway, "sandbox deletion failed")
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
	default:
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Time{})
		_ = rc.SetWriteDeadline(time.Time{})
		op := "exec"
		var input io.Reader = r.Body
		deny := false
		if r.Method == http.MethodPatch {
			op = "network"
			var body struct {
				Network *sandbox.Policy `json:"network"`
			}
			if !decodeStrictBody(w, r, &body) {
				return
			}
			if body.Network == nil {
				writeError(w, http.StatusBadRequest, "missing network policy")
				return
			}
			deny = len(body.Network.Allow) == 0
			data, err := json.Marshal(body)
			if err != nil {
				writeError(w, http.StatusBadRequest, "invalid network policy")
				return
			}
			input = bytes.NewReader(data)
		}
		resp, err := s.callSandbox(r.Context(), box.Host, r.Method, input, id, op)
		if err == nil {
			defer func() { _ = resp.Body.Close() }()
		}
		if err != nil || deny && resp.StatusCode != http.StatusOK {
			if deny {
				if err := s.destroyInstance(context.WithoutCancel(r.Context()), box); err != nil {
					s.cfg.Logger.Error("cannot destroy sandbox after egress revocation failed", "id", id, "err", auth.SanitizeError(err))
				}
			}
			writeError(w, http.StatusInternalServerError, "sandbox operation failed")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}
}

func (s *Server) destroyInstance(ctx context.Context, box store.Instance) error {
	if err := s.deleteSandbox(ctx, box.Host, box.ID); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	if _, err := s.store.ConfirmExit(ctx, box.WorkerID, s.cfg.Now()); err != nil {
		return err
	}
	s.reconcile(ctx)
	return nil
}

func (s *Server) preview(w http.ResponseWriter, r *http.Request, box store.Instance) {
	endpoint, err := s.sandboxURL(box.Host, box.ID, "proxy")
	if err != nil {
		writeError(w, http.StatusBadGateway, "invalid agent")
		return
	}
	target, err := url.Parse(endpoint)
	if err != nil {
		writeError(w, http.StatusBadGateway, "invalid agent URL")
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})
	proxy := httputil.ReverseProxy{
		FlushInterval: -1, Transport: sandboxClient.Transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Path = "/" + r.PathValue("rest")
			pr.Out.URL.RawPath = ""
			pr.SetURL(target)
			pr.Out.URL.RawQuery = r.URL.RawQuery
			pr.Out.Header.Del("X-Agent37-Key")
			pr.Out.Header.Set("Authorization", "Bearer "+s.tokens[box.Host])
		},
	}
	proxy.ServeHTTP(w, r)
}
