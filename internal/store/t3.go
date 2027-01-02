//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/allocator"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

var ErrInvalidBatch = errors.New("invalid batch")

type BatchRequest struct {
	BatchRunID              string                         `json:"batchRunId"`
	BatchKey                string                         `json:"batchKey"`
	ControllerHost          string                         `json:"controllerHost"`
	ControllerEnvironmentID string                         `json:"controllerEnvironmentId"`
	Repo                    string                         `json:"repo"`
	CheckoutDir             string                         `json:"checkoutDir"`
	OS                      string                         `json:"os,omitempty"`
	RequiredCapabilities    []string                       `json:"requiredCapabilities,omitempty"`
	AllowLaptop             bool                           `json:"allowLaptop,omitempty"`
	AccountsByHost          map[string]map[string][]string `json:"accountsByHost,omitempty"`
	PreferredProjects       map[string]string              `json:"preferredProjects,omitempty"`
	Requirements            []BatchRequirement             `json:"requirements"`
	Deliveries              []BatchDelivery                `json:"deliveries"`
}

type BatchRequirement struct {
	DriverKind string `json:"driverKind"`
	Model      string `json:"model"`
	Option     struct {
		ID    string `json:"id"`
		Value any    `json:"value"`
	} `json:"option"`
}

type BatchDelivery struct {
	Lineage               string `json:"lineage"`
	Generation            int    `json:"generation"`
	DeliveryKey           string `json:"deliveryKey"`
	RetainedHost          string `json:"retainedHost,omitempty"`
	RetainedEnvironmentID string `json:"retainedEnvironmentId,omitempty"`
	RetainedProject       string `json:"retainedProject,omitempty"`
}

type t3Reservation struct {
	ReservationRequest
	BatchRunID              string `json:"batchRunId"`
	BatchKey                string `json:"batchKey"`
	DeliveryKey             string `json:"deliveryKey"`
	Repo                    string `json:"repo"`
	Lineage                 string `json:"lineage"`
	Generation              int    `json:"generation"`
	ControllerHost          string `json:"controllerHost"`
	ControllerEnvironmentID string `json:"controllerEnvironmentId"`
}

type BatchItem struct {
	Lineage       string         `json:"lineage"`
	Generation    int            `json:"generation"`
	DeliveryKey   string         `json:"deliveryKey"`
	Outcome       scorer.Outcome `json:"outcome"`
	Reason        string         `json:"reason,omitempty"`
	ReservationID string         `json:"reservationId,omitempty"`
	*BatchPlacement
}

type BatchPlacement struct {
	AssignmentID   string  `json:"assignmentId"`
	LeaseID        string  `json:"leaseId"`
	Host           string  `json:"host"`
	Retained       bool    `json:"retained"`
	Score          float64 `json:"score"`
	ObservedActive int     `json:"observedActive"`
	scorer.T3LaunchTarget
}

func (b BatchRequest) reservations() ([]t3Reservation, error) {
	if strings.TrimSpace(b.BatchRunID) == "" || strings.TrimSpace(b.BatchKey) == "" || strings.TrimSpace(b.Repo) == "" || b.ControllerHost == "" || b.ControllerEnvironmentID == "" || len(b.Deliveries) == 0 {
		return nil, fmt.Errorf("%w: batchRunId, batchKey, repo, controllerHost, controllerEnvironmentId and deliveries are required", ErrInvalidBatch)
	}
	repo := strings.ToLower(b.Repo)
	t := scorer.T3Requirements{
		Repo: repo, CheckoutDir: b.CheckoutDir, ControllerHost: b.ControllerHost, ControllerEnvironmentID: b.ControllerEnvironmentID,
		AccountsByHost: b.AccountsByHost, PreferredProjects: b.PreferredProjects,
	}
	for _, r := range b.Requirements {
		if r.DriverKind == "" || r.Model == "" {
			return nil, fmt.Errorf("%w: driverKind and model are required", ErrInvalidBatch)
		}
		match := "exact"
		if r.Model == "opus" || r.Model == "claude-opus-*" {
			match = "opus-family"
		}
		t.Requirements = append(t.Requirements, scorer.ModelRequirement{DriverKind: r.DriverKind, Model: r.Model, Match: match, OptionID: r.Option.ID, OptionValue: r.Option.Value})
	}
	seen, keys := map[string]bool{}, map[string]bool{}
	var requests []t3Reservation
	for _, d := range b.Deliveries {
		if strings.TrimSpace(d.Lineage) == "" || strings.TrimSpace(d.DeliveryKey) == "" || d.Generation <= 0 {
			return nil, fmt.Errorf("%w: lineage, deliveryKey and a positive generation are required", ErrInvalidBatch)
		}
		key := "run-these:" + repo + ":" + d.Lineage + ":" + strconv.Itoa(d.Generation)
		if seen[key] || keys[d.DeliveryKey] {
			return nil, fmt.Errorf("%w: duplicate delivery", ErrInvalidBatch)
		}
		seen[key], keys[d.DeliveryKey] = true, true
		target := t
		if d.RetainedHost != "" {
			target.RetainedEnvironmentID = d.RetainedEnvironmentID
			if d.RetainedProject != "" {
				target.PreferredProjects = maps.Clone(b.PreferredProjects)
				if target.PreferredProjects == nil {
					target.PreferredProjects = map[string]string{}
				}
				target.PreferredProjects[d.RetainedHost] = d.RetainedProject
			}
		}
		req, err := (ReservationRequest{IdempotencyKey: key, BasePriority: 4, Lifecycle: LifecycleT3RunVerified,
			ResourceVector: scorer.ResourceVector{WorkloadKind: "run-these", OS: b.OS, RequiredCapabilities: b.RequiredCapabilities, AllowLaptop: b.AllowLaptop, RetainedHost: d.RetainedHost, T3: &target}}).Normalize()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidBatch, err)
		}
		requests = append(requests, t3Reservation{
			ReservationRequest: req, BatchRunID: b.BatchRunID, BatchKey: b.BatchKey, DeliveryKey: d.DeliveryKey,
			Repo: repo, Lineage: d.Lineage, Generation: d.Generation, ControllerHost: b.ControllerHost, ControllerEnvironmentID: b.ControllerEnvironmentID,
		})
	}
	return requests, nil
}

func (s *Store) AssignBatch(ctx context.Context, b BatchRequest, now func() time.Time, fleet Fleet, agingRate float64) ([]BatchItem, error) {
	requests, err := b.reservations()
	if err != nil {
		return nil, err
	}
	items := make([]BatchItem, len(requests))
	var failedLeases []string
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		created := now().UnixNano()
		for _, retained := range []bool{true, false} {
			for i, req := range requests {
				if (req.RetainedHost != "") != retained {
					continue
				}
				data, err := json.Marshal(req)
				if err != nil {
					return err
				}
				id, inserted, err := ensureReservation(ctx, tx, req.ReservationRequest, data, created)
				if err != nil {
					return err
				}
				if inserted {
					created++
				}
				items[i] = BatchItem{Lineage: req.Lineage, Generation: req.Generation, DeliveryKey: req.DeliveryKey, ReservationID: id}
			}
		}
		hosts := fleet()
		if err := s.dispatch(ctx, tx, now, func() []scorer.Host { return hosts }, agingRate); err != nil {
			return err
		}
		for i, req := range requests {
			failedLease, err := items[i].resolve(ctx, tx, req.ResourceVector, hosts, now())
			if err != nil {
				return err
			}
			if failedLease != "" {
				failedLeases = append(failedLeases, failedLease)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.workflowMu.Lock()
	defer s.workflowMu.Unlock()
	for _, lease := range failedLeases {
		delete(s.workflowLeases, lease)
	}
	return items, nil
}

func (item *BatchItem) resolve(ctx context.Context, tx *sql.Tx, req scorer.ResourceVector, hosts []scorer.Host, now time.Time) (failedLease string, err error) {
	r, err := loadReservation(ctx, tx, item.ReservationID)
	if err != nil {
		return "", err
	}
	item.Outcome, item.Reason = r.Outcome, r.Reason
	switch r.State {
	case StateReleased:
		item.Outcome, item.Reason = outcomeReleased, "reservation already released"
		return "", nil
	case StatePending, StateFailed:
		return "", nil
	}
	var target scorer.T3LaunchTarget
	status, reason := scorer.StatusImpossible, r.Host+": not in the hosts registry"
	if i := slices.IndexFunc(hosts, func(h scorer.Host) bool { return h.Config.Host == r.Host }); i >= 0 {
		if hosts[i].Freshness != telemetry.FreshnessFresh {
			item.Outcome, item.Reason = scorer.OutcomeQueued, "assigned host has no fresh telemetry"
			return "", nil
		}
		target, status, reason = scorer.ResolveT3Target(req, hosts[i])
	}
	switch status {
	case scorer.StatusEligible:
	case scorer.StatusImpossible:
		item.Outcome, item.Reason = scorer.OutcomeRejected, reason
		if req.RetainedHost != "" {
			item.Outcome = scorer.OutcomeRetainedHostUnreachable
		}
		return r.LeaseID, failAssigned(ctx, tx, r, req, item.Outcome, reason, now)
	default:
		item.Outcome, item.Reason = scorer.OutcomeQueued, reason
		return "", nil
	}
	placement := &BatchPlacement{AssignmentID: r.AssignmentID, LeaseID: r.LeaseID, Host: r.Host, Retained: req.RetainedHost != "", T3LaunchTarget: target}
	err = tx.QueryRowContext(ctx, `SELECT score,(SELECT count(*) FROM reservations WHERE host=? AND id<>? AND state IN ('active','granted','unknown'))
		FROM placement_decisions WHERE reservation_id=? AND outcome='placed'`, r.Host, r.ID, r.ID).Scan(&placement.Score, &placement.ObservedActive)
	item.BatchPlacement = placement
	return "", err
}

func failAssigned(ctx context.Context, tx *sql.Tx, r Reservation, req scorer.ResourceVector, outcome scorer.Outcome, reason string, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE assignments SET state = 'released', updated_at = ? WHERE reservation_id = ?`, now.UnixNano(), r.ID); err != nil {
		return err
	}
	return persist(ctx, tx, allocator.Placement{
		Request:           allocator.Request{ID: r.ID, Resources: req},
		EffectivePriority: float64(r.BasePriority),
		Decision:          scorer.Decision{Outcome: outcome, Host: r.Host, Reason: reason, Candidates: []scorer.Candidate{}},
	}, LifecycleT3RunVerified, "", now)
}

func (s *Store) OpenT3RunChecks(ctx context.Context) ([]telemetry.T3RunCheck, error) {
	return queryAll(ctx, s.db, func(rows *sql.Rows) (c telemetry.T3RunCheck, err error) {
		err = rows.Scan(&c.ReservationID, &c.BatchRunID, &c.BatchKey, &c.DeliveryKey, &c.ControllerHost)
		return c, err
	}, `SELECT id,json_extract(request_hash,'$.batchRunId'),json_extract(request_hash,'$.batchKey'),
		json_extract(request_hash,'$.deliveryKey'),json_extract(request_hash,'$.controllerHost')
		FROM reservations WHERE state IN ('pending','granted','active','unknown')
		AND json_extract(request_hash,'$.lifecycle')='t3-run-verified' AND json_extract(request_hash,'$.deliveryKey') IS NOT NULL
		ORDER BY created_at`)
}

func (s *Store) WorkflowLeases() []scorer.WorkflowLease {
	s.workflowMu.RLock()
	defer s.workflowMu.RUnlock()
	return slices.Collect(maps.Values(s.workflowLeases))
}

func (s *Store) ApplyT3RunProofs(ctx context.Context, controllerHost string, proofs []telemetry.T3RunProof, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	updates := make(map[string]scorer.WorkflowLease)
	for _, proof := range proofs {
		var state State
		var lease scorer.WorkflowLease
		err := tx.QueryRowContext(ctx, `SELECT state,host,lease_id,json_extract(request_hash,'$.controllerEnvironmentId')
		FROM reservations WHERE id=? AND state IN ('pending','granted','active','unknown')
		AND json_extract(request_hash,'$.lifecycle')='t3-run-verified'
		AND json_extract(request_hash,'$.controllerHost')=? AND json_extract(request_hash,'$.batchRunId')=?
		AND json_extract(request_hash,'$.deliveryKey')=?`, proof.ReservationID, controllerHost, proof.BatchRunID, proof.DeliveryKey).Scan(&state, &lease.Host, &lease.LeaseID, &lease.EnvironmentID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		ended := proof.Ended && len(proof.ActiveRunIDs) == 0
		if state == StatePending {
			if ended {
				if _, err := tx.ExecContext(ctx, `UPDATE reservations SET state='released', updated_at=? WHERE id=? AND state='pending'`, now.UnixNano(), proof.ReservationID); err != nil {
					return err
				}
			}
			continue
		}
		if ended {
			if err := setReleased(ctx, tx, proof.ReservationID, now); err != nil {
				return err
			}
			if err := recordRelease(ctx, tx, proof.ReservationID, "controller verified T3 run ended", now); err != nil {
				return err
			}
			updates[lease.LeaseID] = scorer.WorkflowLease{}
		} else {
			lease.DeliveryRunID, lease.ActiveRunIDs = proof.DeliveryRunID, proof.ActiveRunIDs
			updates[lease.LeaseID] = lease
		}
	}
	s.workflowMu.Lock()
	defer s.workflowMu.Unlock()
	if err := tx.Commit(); err != nil {
		return err
	}
	for id, lease := range updates {
		if lease.LeaseID == "" {
			delete(s.workflowLeases, id)
		} else {
			s.workflowLeases[id] = lease
		}
	}
	return nil
}
