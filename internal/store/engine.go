//go:build unix

package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/fleetinator/internal/allocator"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
)

const outcomeReleased scorer.Outcome = "released"

type Lifecycle string

const (
	LifecycleWorkerBacked  Lifecycle = "worker-backed"
	LifecycleHeartbeat     Lifecycle = "heartbeat"
	LifecycleT3RunVerified Lifecycle = "t3-run-verified"
)

type State string

const (
	StatePending    State = "pending"
	StateGranted    State = "granted"
	StateActive     State = "active"
	StateUnknown    State = "unknown"
	StateReleased   State = "released"
	StateFailed     State = "failed"
	StateOverflowed State = "overflowed"
)

type WorkerState string

const (
	WorkerStarting      WorkerState = "starting"
	WorkerDraining      WorkerState = "draining"
	WorkerUnknown       WorkerState = "unknown"
	WorkerExited        WorkerState = "exited"
	WorkerForceReleased WorkerState = "force_released"
)

type ReservationRequest struct {
	Template       string            `json:"template,omitempty"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	IdempotencyKey string            `json:"idempotencyKey"`
	BasePriority   int               `json:"basePriority"`
	Lifecycle      Lifecycle         `json:"lifecycle,omitempty"`
	WorktreePath   string            `json:"worktreePath,omitempty"`
	scorer.ResourceVector
}

// Normalize validates the request and returns its canonical form, so that equal requests compare equal.
func (r ReservationRequest) Normalize() (ReservationRequest, error) {
	if r.IdempotencyKey == "" {
		return r, errors.New("idempotencyKey is required")
	}
	if r.BasePriority < allocator.HighestPriority || r.BasePriority > allocator.LowestPriority {
		return r, fmt.Errorf("basePriority must be %d..%d", allocator.HighestPriority, allocator.LowestPriority)
	}
	if err := r.Validate(); err != nil {
		return r, err
	}
	if r.WorktreePath != "" {
		if !filepath.IsAbs(r.WorktreePath) {
			return r, errors.New("worktreePath must be absolute")
		}
		r.WorktreePath = filepath.Clean(r.WorktreePath)
	}
	switch {
	case r.SlotKind != "" && (r.Lifecycle == "" || r.Lifecycle == LifecycleWorkerBacked):
		r.Lifecycle = LifecycleWorkerBacked
	case r.SlotKind == scorer.UnfretMacSlot:
		if r.Lifecycle != LifecycleHeartbeat {
			return r, fmt.Errorf("an unfret-mac request must use lifecycle %q or %q", LifecycleWorkerBacked, LifecycleHeartbeat)
		}
	case r.SlotKind != "":
		return r, fmt.Errorf("a request with slotKind must use lifecycle %q", LifecycleWorkerBacked)
	case r.Lifecycle == "" || r.Lifecycle == LifecycleHeartbeat:
		r.Lifecycle = LifecycleHeartbeat
	case r.Lifecycle != LifecycleT3RunVerified:
		return r, fmt.Errorf("a request without slotKind must use lifecycle %q or %q", LifecycleHeartbeat, LifecycleT3RunVerified)
	}
	r.RequiredCapabilities = slices.Compact(slices.Sorted(slices.Values(r.RequiredCapabilities)))
	r.ExcludeHosts = slices.Compact(slices.Sorted(slices.Values(r.ExcludeHosts)))
	return r, nil
}

type Reservation struct {
	ID             string         `json:"id"`
	IdempotencyKey string         `json:"idempotencyKey"`
	WorkloadKind   string         `json:"workloadKind"`
	BasePriority   int            `json:"basePriority"`
	State          State          `json:"state"`
	Outcome        scorer.Outcome `json:"outcome"`
	Reason         string         `json:"reason,omitempty"`
	Host           string         `json:"host,omitempty"`
	SlotKind       string         `json:"slotKind,omitempty"`
	SlotIndex      int            `json:"slotIndex,omitempty"`
	LeaseID        string         `json:"leaseId,omitempty"`
	AssignmentID   string         `json:"assignmentId,omitempty"`
	WorkerID       string         `json:"workerId,omitempty"`
	WorkerState    WorkerState    `json:"workerState,omitempty"`
	BootID         string         `json:"bootId,omitempty"`
	WorktreePath   string         `json:"worktreePath,omitempty"`
	CPUCores       float64        `json:"cpuCores"`
	MemGB          float64        `json:"memGb"`
	ExpiresAt      *time.Time     `json:"expiresAt,omitempty"`
	CreatedAt      time.Time      `json:"createdAt"`
	UpdatedAt      time.Time      `json:"updatedAt"`
}

type DecisionRecord struct {
	ID                int64           `json:"id"`
	ReservationID     string          `json:"reservationId"`
	WorkloadKind      string          `json:"workloadKind"`
	SelectedHost      string          `json:"selectedHost,omitempty"`
	Outcome           scorer.Outcome  `json:"outcome"`
	EffectivePriority float64         `json:"effectivePriority"`
	Score             float64         `json:"score"`
	Candidates        json.RawMessage `json:"candidates"`
	Reason            string          `json:"reason,omitempty"`
	CreatedAt         time.Time       `json:"createdAt"`
}

// Fleet returns the live configuration and telemetry of every registered host.
type Fleet func() []scorer.Host

type HostOccupancy struct {
	Drained     bool
	DrainReason string
	Allocations []scorer.Allocation
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func queryEach[T any](ctx context.Context, q querier, scan func(*sql.Rows) (T, error), each func(T) error, query string, args ...any) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return err
		}
		if err := each(v); err != nil {
			return err
		}
	}
	return rows.Err()
}

func queryAll[T any](ctx context.Context, q querier, scan func(*sql.Rows) (T, error), query string, args ...any) ([]T, error) {
	out := []T{}
	err := queryEach(ctx, q, scan, func(v T) error {
		out = append(out, v)
		return nil
	}, query, args...)
	return out, err
}

func scanString(rows *sql.Rows) (s string, err error) {
	return s, rows.Scan(&s)
}

type statement struct {
	query string
	args  []any
}

func execAll(ctx context.Context, tx *sql.Tx, statements ...statement) error {
	for _, st := range statements {
		if _, err := tx.ExecContext(ctx, st.query, st.args...); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func newID(prefix string) string {
	return prefix + "_" + strings.ToLower(rand.Text())
}

func fromNanos(n int64) time.Time {
	return time.Unix(0, n).UTC()
}

// Reserve records the request and runs a dispatch pass in one transaction. A replayed idempotency key returns the stored reservation.
func (s *Store) Reserve(ctx context.Context, req ReservationRequest, now func() time.Time, fleet Fleet, agingRate float64) (res Reservation, created bool, err error) {
	canonical, err := json.Marshal(req)
	if err != nil {
		return Reservation{}, false, err
	}
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		id, inserted, err := ensureReservation(ctx, tx, req, canonical, now().UnixNano())
		if err != nil {
			return err
		}
		created = inserted
		if !created {
			res, err = loadReservation(ctx, tx, id)
			return err
		}
		if err := s.dispatch(ctx, tx, now, fleet, agingRate); err != nil {
			return err
		}
		res, err = loadReservation(ctx, tx, id)
		return err
	})
	if err != nil {
		return Reservation{}, false, err
	}
	return res, created, nil
}

func ensureReservation(ctx context.Context, tx *sql.Tx, req ReservationRequest, canonical []byte, createdAt int64) (string, bool, error) {
	var id, stored string
	err := tx.QueryRowContext(ctx, `SELECT id, request_hash FROM reservations WHERE idempotency_key = ?`, req.IdempotencyKey).Scan(&id, &stored)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		id = newID("rsv")
		return id, true, insertReservation(ctx, tx, id, req, canonical, createdAt)
	case err == nil && stored != string(canonical):
		return "", false, fmt.Errorf("%w: idempotencyKey was already used with a different request", ErrConflict)
	default:
		return id, false, err
	}
}

func insertReservation(ctx context.Context, tx *sql.Tx, id string, req ReservationRequest, canonical []byte, createdAt int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO reservations
			(id, idempotency_key, request_hash, workload_kind, base_priority, slot_kind, cpu_cores, mem_gb, sim_user,
			 needs_simulator, worktree_path, retained_host, overflow, state, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, req.IdempotencyKey, string(canonical), req.WorkloadKind, req.BasePriority, req.SlotKind, req.CPUCores, req.MemGB, req.SimUser,
		req.NeedsSimulator, req.WorktreePath, req.RetainedHost, req.Overflow, StatePending, createdAt, createdAt); err != nil {
		return fmt.Errorf("insert reservation: %w", err)
	}
	return nil
}

// Dispatch runs one placement pass over every pending reservation.
func (s *Store) Dispatch(ctx context.Context, now func() time.Time, fleet Fleet, agingRate float64) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		return s.dispatch(ctx, tx, now, fleet, agingRate)
	})
}

type pendingReservation struct {
	allocator.Request
	lifecycle Lifecycle
	ci        bool
}

func scanPending(rows *sql.Rows) (pendingReservation, error) {
	var (
		p         pendingReservation
		canonical string
		createdAt int64
		req       ciReservation
	)
	if err := rows.Scan(&p.ID, &canonical, &createdAt); err != nil {
		return p, err
	}
	if err := json.Unmarshal([]byte(canonical), &req); err != nil {
		return p, fmt.Errorf("decode reservation %s: %w", p.ID, err)
	}
	p.lifecycle = req.Lifecycle
	p.ci = req.ScaleSetID > 0
	p.BasePriority = req.BasePriority
	p.CreatedAt = fromNanos(createdAt)
	p.WorktreePath = req.WorktreePath
	p.Resources = req.ResourceVector
	return p, nil
}

func readPending(ctx context.Context, q querier) ([]allocator.Request, map[string]pendingReservation, error) {
	pending, err := queryAll(ctx, q, scanPending, `SELECT id, request_hash, created_at FROM reservations WHERE state = 'pending'`)
	if err != nil {
		return nil, nil, fmt.Errorf("read pending reservations: %w", err)
	}
	requests := make([]allocator.Request, len(pending))
	byID := make(map[string]pendingReservation, len(pending))
	for i, p := range pending {
		requests[i] = p.Request
		byID[p.ID] = p
	}
	return requests, byID, nil
}

func (s *Store) planPending(requests []allocator.Request, pending map[string]pendingReservation, hosts []scorer.Host, now time.Time, agingRate float64, preview ...allocator.Request) ([]allocator.Placement, []scorer.Host) {
	var ci, ordinary []allocator.Request
	for _, r := range requests {
		if pending[r.ID].ci {
			ci = append(ci, r)
		} else {
			ordinary = append(ordinary, r)
		}
	}
	probes := s.unfilledProbes.Load()
	var missing []allocator.Request
	if probes != nil {
		missing = *probes
	}
	if len(ci) == 0 && len(missing) == 0 {
		return allocator.Plan(ordinary, hosts, now, agingRate)
	}
	waiting := slices.Concat(ordinary, preview)
	plan, hosts := allocator.Plan(ci, hosts, now, agingRate)
	for i, probe := range missing {
		d := scorer.Pick(probe.Resources, hosts)
		if d.Outcome != scorer.OutcomePlaced {
			continue
		}
		best := d.Candidates[0]
		if len(d.Candidates) > 1 && d.Candidates[1].Status == scorer.StatusEligible {
			sole := allocator.SoleHosts(hosts, missing[i+1:], waiting)
			for _, c := range d.Candidates[1:] {
				if c.Status != scorer.StatusEligible {
					break
				}
				if slices.Compare(sole[c.Host], sole[best.Host]) < 0 {
					best = c
				}
			}
		}
		h := slices.IndexFunc(hosts, func(h scorer.Host) bool { return h.Config.Host == best.Host })
		allocator.Allocate(&hosts[h], probe.Resources, best.SlotIndex, now)
		hosts[h].Allocations[len(hosts[h].Allocations)-1].Offered = true
	}
	queue, hosts := allocator.Plan(ordinary, hosts, now, agingRate)
	return append(plan, queue...), hosts
}

func (s *Store) dispatch(ctx context.Context, tx *sql.Tx, now func() time.Time, fleet Fleet, agingRate float64) error {
	requests, pending, err := readPending(ctx, tx)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		return nil
	}
	hosts, err := occupiedFleet(ctx, tx, fleet)
	if err != nil {
		return err
	}
	bootIDs := make(map[string]string, len(hosts))
	for _, h := range hosts {
		if h.Report != nil {
			bootIDs[h.Config.Host] = h.Report.BootID
		}
	}
	grantedAt := now()
	plan, _ := s.planPending(requests, pending, hosts, grantedAt, agingRate)
	for _, p := range plan {
		if err := persist(ctx, tx, p, pending[p.Request.ID].lifecycle, bootIDs[p.Decision.Host], grantedAt); err != nil {
			return fmt.Errorf("persist decision for %s: %w", p.Request.ID, err)
		}
	}
	return nil
}

func persist(ctx context.Context, tx *sql.Tx, p allocator.Placement, lifecycle Lifecycle, bootID string, now time.Time) error {
	id, d, ts := p.Request.ID, p.Decision, now.UnixNano()
	switch d.Outcome {
	case scorer.OutcomeQueued:
		var recorded bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM placement_decisions WHERE reservation_id = ?)`, id).Scan(&recorded); err != nil || recorded {
			return err
		}
	case scorer.OutcomePlaced:
		if err := grant(ctx, tx, p, lifecycle, bootID, ts); err != nil {
			return err
		}
	case scorer.OutcomeOverflowCloud:
		if err := execAll(ctx, tx,
			statement{`UPDATE reservations SET state = 'overflowed', updated_at = ? WHERE id = ?`, []any{ts, id}},
			insertAssignment(p, lifecycle, StateOverflowed, "", nil, nil, ts),
		); err != nil {
			return err
		}
	case scorer.OutcomeRejected, scorer.OutcomeRetainedHostUnreachable:
		if _, err := tx.ExecContext(ctx, `UPDATE reservations SET state = 'failed', updated_at = ? WHERE id = ?`, ts, id); err != nil {
			return err
		}
	}
	candidates, err := json.Marshal(d.Candidates)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO placement_decisions
		(reservation_id, workload_kind, selected_host, outcome, effective_priority, score, candidates_json, reason, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, p.Request.Resources.WorkloadKind, d.Host, d.Outcome, p.EffectivePriority, d.Score, string(candidates), d.Reason, ts)
	return err
}

func grant(ctx context.Context, tx *sql.Tx, p allocator.Placement, lifecycle Lifecycle, bootID string, ts int64) error {
	id, d := p.Request.ID, p.Decision
	leaseID := newID("lease")
	state := StateActive
	var workerID *string
	var expiresAt *int64
	switch lifecycle {
	case LifecycleWorkerBacked:
		state = StateGranted
		worker := newID("wrk")
		var ci ciReservation
		if slices.Contains(p.Request.Resources.RequiredCapabilities, "fleetinator-ci") {
			var canonical string
			if err := tx.QueryRowContext(ctx, "SELECT request_hash FROM reservations WHERE id = ?", id).Scan(&canonical); err != nil {
				return err
			}
			if err := json.Unmarshal([]byte(canonical), &ci); err != nil {
				return err
			}
			if ci.ScaleSetID > 0 {
				leaseID = ci.IdempotencyKey
			}
		}
		workerID = &worker
		if _, err := tx.ExecContext(ctx, `INSERT INTO workers
			(id, host, slot_kind, slot_index, boot_id, reservation_id, state, last_heartbeat_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			worker, d.Host, p.Request.Resources.SlotKind, d.SlotIndex, bootID, id, WorkerStarting, ts, ts, ts); err != nil {
			return err
		}
		if ci.ScaleSetID > 0 {
			name := fmt.Sprintf("%s-slot-%d-%s", d.Host, d.SlotIndex, worker[4:16])
			if _, err := tx.ExecContext(ctx, `INSERT INTO ci_runners (worker_id, scale_set_name, scale_set_id, state, runner_name, updated_at)
				VALUES (?, ?, ?, 'offered', ?, ?)`, worker, ci.ScaleSetName, ci.ScaleSetID, name, ts); err != nil {
				return err
			}
		}
	case LifecycleHeartbeat:
		expiry := ts + int64(telemetry.SilentAfter)
		expiresAt = &expiry
	}
	return execAll(ctx, tx,
		statement{
			`UPDATE reservations SET host = ?, slot_index = ?, worker_id = ?, state = ?, lease_id = ?, expires_at = ?, updated_at = ? WHERE id = ?`,
			[]any{d.Host, d.SlotIndex, workerID, state, leaseID, expiresAt, ts, id},
		},
		insertAssignment(p, lifecycle, StateActive, leaseID, workerID, expiresAt, ts),
	)
}

func insertAssignment(p allocator.Placement, lifecycle Lifecycle, state State, leaseID string, workerID *string, expiresAt *int64, ts int64) statement {
	r := p.Request.Resources
	return statement{
		`INSERT INTO assignments
		(id, reservation_id, worker_id, lease_id, workload_kind, host, slot_kind, slot_index, worktree_path, lifecycle, state, expires_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		[]any{newID("asg"), p.Request.ID, workerID, leaseID, r.WorkloadKind, p.Decision.Host, r.SlotKind, p.Decision.SlotIndex, p.Request.WorktreePath, lifecycle, state, expiresAt, ts, ts},
	}
}

func occupiedFleet(ctx context.Context, q querier, fleet Fleet) ([]scorer.Host, error) {
	hosts := fleet()
	occupancy, err := readOccupancy(ctx, q)
	if err != nil {
		return nil, err
	}
	for i := range hosts {
		o := occupancy[hosts[i].Config.Host]
		hosts[i].Drained, hosts[i].Allocations = o.Drained, o.Allocations
		for j := range o.Allocations {
			o.Allocations[j].PendingSample = o.Allocations[j].PendingSample || !o.Allocations[j].GrantedAt.Before(hosts[i].ReceivedAt)
		}
	}
	return hosts, nil
}

func readOccupancy(ctx context.Context, q querier) (map[string]HostOccupancy, error) {
	type hostAllocation struct {
		host string
		scorer.Allocation
	}
	allocations, err := queryAll(ctx, q, func(rows *sql.Rows) (a hostAllocation, err error) {
		var grantedAt int64
		err = rows.Scan(&a.host, &a.LeaseID, &a.SlotKind, &a.SlotIndex, &a.CPUCores, &a.MemGB, &a.DiskGB, &a.Volume, &a.NeedsSimulator, &a.Unknown, &grantedAt, &a.PendingSample, &a.Offered)
		a.GrantedAt = fromNanos(grantedAt)
		return a, err
	}, `SELECT r.host, r.lease_id, r.slot_kind, r.slot_index, r.cpu_cores, r.mem_gb,
		COALESCE(json_extract(r.request_hash, '$.diskGb'), 0), COALESCE(json_extract(r.request_hash, '$.requiredVolume'), ''),
		r.needs_simulator, r.state = 'unknown', a.created_at,
		COALESCE(c.state IN ('offered','issuing','starting'), r.slot_kind = 'unfret-linux' AND r.state = 'granted'), COALESCE(c.state = 'offered', 0)
		FROM reservations r JOIN assignments a ON a.reservation_id = r.id
		LEFT JOIN ci_runners c ON c.worker_id = r.worker_id
		WHERE r.state IN ('granted', 'active', 'unknown')`)
	if err != nil {
		return nil, fmt.Errorf("read allocations: %w", err)
	}
	type drain struct{ host, reason string }
	drained, err := queryAll(ctx, q, func(rows *sql.Rows) (d drain, err error) {
		return d, rows.Scan(&d.host, &d.reason)
	}, `SELECT host, reason FROM host_drains`)
	if err != nil {
		return nil, fmt.Errorf("read drains: %w", err)
	}
	out := make(map[string]HostOccupancy)
	for _, a := range allocations {
		o := out[a.host]
		o.Allocations = append(o.Allocations, a.Allocation)
		out[a.host] = o
	}
	for _, d := range drained {
		o := out[d.host]
		o.Drained, o.DrainReason = true, d.reason
		out[d.host] = o
	}
	return out, nil
}

func (s *Store) OccupiedFleet(ctx context.Context, fleet Fleet) ([]scorer.Host, error) {
	return occupiedFleet(ctx, s.db, fleet)
}

func (s *Store) Occupancy(ctx context.Context) (map[string]HostOccupancy, error) {
	return readOccupancy(ctx, s.db)
}

// Preview scores the request against the live fleet, after every pending reservation, without recording anything.
func (s *Store) Preview(ctx context.Context, req scorer.ResourceVector, now func() time.Time, fleet Fleet, agingRate float64) (d scorer.Decision, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		requests, pending, err := readPending(ctx, tx)
		if err != nil {
			return err
		}
		hosts, err := occupiedFleet(ctx, tx, fleet)
		if err != nil {
			return err
		}
		_, hosts = s.planPending(requests, pending, hosts, now(), agingRate, allocator.Request{Resources: req})
		d, _ = allocator.Pick(req, hosts)
		return nil
	})
	return d, err
}

func (s *Store) Reservation(ctx context.Context, id string) (Reservation, error) {
	return loadReservation(ctx, s.db, id)
}

func loadReservation(ctx context.Context, q querier, id string) (Reservation, error) {
	var (
		r                    Reservation
		expiresAt            *int64
		createdAt, updatedAt int64
	)
	err := q.QueryRowContext(ctx, `SELECT r.id, r.idempotency_key, r.workload_kind, r.base_priority, r.state, d.outcome, d.reason,
			r.host, r.slot_kind, r.slot_index, r.lease_id, COALESCE(a.id, ''), COALESCE(w.id, ''), COALESCE(w.state, ''), COALESCE(w.boot_id, ''),
			r.worktree_path, r.cpu_cores, r.mem_gb, r.expires_at, r.created_at, r.updated_at
		FROM reservations r
		JOIN placement_decisions d ON d.id = (
			SELECT MAX(id) FROM placement_decisions WHERE reservation_id = r.id AND outcome <> 'released')
		LEFT JOIN assignments a ON a.reservation_id = r.id
		LEFT JOIN workers w ON w.id = r.worker_id
		WHERE r.id = ?`, id).Scan(&r.ID, &r.IdempotencyKey, &r.WorkloadKind, &r.BasePriority, &r.State, &r.Outcome, &r.Reason,
		&r.Host, &r.SlotKind, &r.SlotIndex, &r.LeaseID, &r.AssignmentID, &r.WorkerID, &r.WorkerState, &r.BootID,
		&r.WorktreePath, &r.CPUCores, &r.MemGB, &expiresAt, &createdAt, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return r, fmt.Errorf("reservation %q: %w", id, ErrNotFound)
	}
	if err != nil {
		return r, fmt.Errorf("read reservation %q: %w", id, err)
	}
	if expiresAt != nil {
		t := fromNanos(*expiresAt)
		r.ExpiresAt = &t
	}
	r.CreatedAt, r.UpdatedAt = fromNanos(createdAt), fromNanos(updatedAt)
	return r, nil
}

type assignment struct {
	reservationID string
	lifecycle     Lifecycle
	state         State
}

func (s *Store) updateAssignment(ctx context.Context, id string, update func(tx *sql.Tx, a assignment) error) (res Reservation, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		var a assignment
		err := tx.QueryRowContext(ctx, `SELECT reservation_id, lifecycle, state FROM assignments WHERE id = ?`, id).Scan(&a.reservationID, &a.lifecycle, &a.state)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("assignment %q: %w", id, ErrNotFound)
		}
		if err != nil {
			return err
		}
		if err := update(tx, a); err != nil {
			return err
		}
		res, err = loadReservation(ctx, tx, a.reservationID)
		return err
	})
	return res, err
}

func (s *Store) Heartbeat(ctx context.Context, assignmentID string, now time.Time) (Reservation, error) {
	return s.updateAssignment(ctx, assignmentID, func(tx *sql.Tx, a assignment) error {
		if a.lifecycle != LifecycleHeartbeat {
			return fmt.Errorf("%w: a %s assignment does not take heartbeats", ErrConflict, a.lifecycle)
		}
		if a.state != StateActive && a.state != StateUnknown {
			return fmt.Errorf("%w: assignment is %s", ErrConflict, a.state)
		}
		ts, expiry := now.UnixNano(), now.Add(telemetry.SilentAfter).UnixNano()
		return execAll(ctx, tx,
			statement{`UPDATE assignments SET state = 'active', expires_at = ?, updated_at = ? WHERE id = ?`, []any{expiry, ts, assignmentID}},
			statement{`UPDATE reservations SET state = 'active', expires_at = ?, updated_at = ? WHERE id = ?`, []any{expiry, ts, a.reservationID}},
		)
	})
}

func (s *Store) ReleaseReservation(ctx context.Context, reservationID string, now time.Time) (Reservation, error) {
	if _, err := s.db.ExecContext(ctx, `UPDATE reservations SET state = 'released', updated_at = ?
		WHERE id = ? AND state = 'pending'`, now.UnixNano(), reservationID); err != nil {
		return Reservation{}, err
	}
	res, err := s.Reservation(ctx, reservationID)
	if err != nil || res.AssignmentID == "" {
		return res, err
	}
	return s.ReleaseAssignment(ctx, res.AssignmentID, now)
}

// ReleaseAssignment releases a workerless assignment. A worker-backed assignment keeps its slot and its worker starts draining, unless the assignment is unknown.
func (s *Store) ReleaseAssignment(ctx context.Context, assignmentID string, now time.Time) (Reservation, error) {
	res, err := s.updateAssignment(ctx, assignmentID, func(tx *sql.Tx, a assignment) error {
		if a.state != StateActive && a.state != StateUnknown {
			return nil
		}
		if a.lifecycle == LifecycleWorkerBacked {
			if a.state == StateUnknown {
				return fmt.Errorf("%w: assignment is unknown; only confirm-exit, a host reboot or force-release frees its worker", ErrConflict)
			}
			_, err := tx.ExecContext(ctx, `UPDATE workers SET state = 'draining', updated_at = ?
				WHERE reservation_id = ? AND state IN ('starting', 'running')`, now.UnixNano(), a.reservationID)
			return err
		}
		return setReleased(ctx, tx, a.reservationID, now)
	})
	if err == nil && res.State == StateReleased {
		s.workflowMu.Lock()
		delete(s.workflowLeases, res.LeaseID)
		s.workflowMu.Unlock()
	}
	return res, err
}

func setReleased(ctx context.Context, tx *sql.Tx, reservationID string, now time.Time) error {
	args := []any{now.UnixNano(), reservationID}
	return execAll(ctx, tx,
		statement{`UPDATE reservations SET state = 'released', updated_at = ? WHERE id = ?`, args},
		statement{`UPDATE assignments SET state = 'released', updated_at = ? WHERE reservation_id = ?`, args},
	)
}

func releaseWorker(ctx context.Context, tx *sql.Tx, workerID string, final WorkerState, reason string, now time.Time) error {
	var reservationID string
	err := tx.QueryRowContext(ctx, `UPDATE workers SET state = ?, updated_at = ?
		WHERE id = ? AND state NOT IN ('exited', 'force_released') RETURNING reservation_id`, final, now.UnixNano(), workerID).Scan(&reservationID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := setReleased(ctx, tx, reservationID, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE ci_runners SET exited_at = ?1, updated_at = ?1, state = CASE
		WHEN state IN ('offered','cleaning','reaping') THEN 'done'
		ELSE 'exited' END WHERE worker_id = ?2`, now.UnixNano(), workerID); err != nil {
		return err
	}
	return recordRelease(ctx, tx, reservationID, reason, now)
}

func recordRelease(ctx context.Context, tx *sql.Tx, reservationID, reason string, now time.Time) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO placement_decisions
		(reservation_id, workload_kind, selected_host, outcome, effective_priority, score, candidates_json, reason, created_at)
		SELECT id, workload_kind, host, ?, base_priority, 0, '[]', ?, ? FROM reservations WHERE id = ?`,
		outcomeReleased, reason, now.UnixNano(), reservationID)
	return err
}

func (s *Store) WorkerHost(ctx context.Context, workerID string) (host string, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT host FROM workers WHERE id = ?`, workerID).Scan(&host)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("worker %q: %w", workerID, ErrNotFound)
	}
	return host, err
}

func (s *Store) finishWorker(ctx context.Context, workerID string, final WorkerState, reason string, now time.Time) (res Reservation, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		if err := releaseWorker(ctx, tx, workerID, final, reason, now); err != nil {
			return err
		}
		var reservationID string
		err := tx.QueryRowContext(ctx, `SELECT reservation_id FROM workers WHERE id = ?`, workerID).Scan(&reservationID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("worker %q: %w", workerID, ErrNotFound)
		}
		if err != nil {
			return err
		}
		res, err = loadReservation(ctx, tx, reservationID)
		return err
	})
	return res, err
}

func (s *Store) ConfirmExit(ctx context.Context, workerID string, now time.Time) (Reservation, error) {
	return s.finishWorker(ctx, workerID, WorkerExited, "host confirmed exit and cleanup", now)
}

func (s *Store) ForceRelease(ctx context.Context, workerID, reason string, now time.Time) (Reservation, error) {
	return s.finishWorker(ctx, workerID, WorkerForceReleased, "operator force-release: "+reason, now)
}

// ReleasePreBoot releases every worker that a host started before the boot it now reports.
func (s *Store) ReleasePreBoot(ctx context.Context, host string, currentBootID func() string, now time.Time) (released int, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		bootID := currentBootID()
		if bootID == "" {
			return nil
		}
		workers, err := queryAll(ctx, tx, scanString, `SELECT id FROM workers
			WHERE host = ? AND boot_id <> ? AND state IN ('starting', 'running', 'draining', 'unknown')`, host, bootID)
		if err != nil {
			return err
		}
		for _, id := range workers {
			if err := releaseWorker(ctx, tx, id, WorkerExited, "host rebooted: bootId is now "+bootID, now); err != nil {
				return err
			}
		}
		released = len(workers)
		return nil
	})
	return released, err
}

func macSlotVacant(rec telemetry.CachedReport, freshness telemetry.Freshness, leaseID string, expiresAt time.Time) bool {
	identified := make(map[int]bool)
	for _, h := range rec.Report.HeavySlotHolders {
		if h.Malformed || h.Label == "" || h.LeaseID == leaseID || (h.LeaseID == "" && h.Label == scorer.UnfretMacWorker) {
			return false
		}
		identified[h.Slot] = true
	}
	return freshness == telemetry.FreshnessFresh && rec.ReceivedAt.After(expiresAt) && rec.Report.HeavySlotError == "" &&
		!slices.ContainsFunc(rec.Report.HeavySlots, func(slot int) bool { return !identified[slot] })
}

// MarkSilent keeps silent work in unknown state until a release or proof of vacancy.
func (s *Store) MarkSilent(ctx context.Context, now time.Time, cache *telemetry.Cache) error {
	type live struct {
		reservationID, leaseID, host, slotKind string
		state                                  State
		lifecycle                              Lifecycle
		expiresAt                              *int64
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		rows, err := queryAll(ctx, tx, func(rows *sql.Rows) (l live, err error) {
			return l, rows.Scan(&l.reservationID, &l.leaseID, &l.host, &l.lifecycle, &l.expiresAt, &l.slotKind, &l.state)
		}, `SELECT reservation_id, lease_id, host, lifecycle, expires_at, slot_kind, state FROM assignments a
			WHERE (state = 'active' OR (state = 'unknown' AND lifecycle = 'heartbeat' AND slot_kind = ?))
			AND NOT EXISTS (SELECT 1 FROM ci_runners c WHERE c.worker_id=a.worker_id AND c.state='offered')`, scorer.UnfretMacSlot)
		if err != nil {
			return err
		}
		ts := now.UnixNano()
		for _, l := range rows {
			switch l.lifecycle {
			case LifecycleT3RunVerified:
				continue
			case LifecycleHeartbeat:
				if *l.expiresAt > ts {
					continue
				}
			case LifecycleWorkerBacked:
				rec, freshness := cache.Get(l.host)
				if freshness != telemetry.FreshnessSilent && freshness != telemetry.FreshnessMissing {
					continue
				}
				var lastSeen int64
				if !rec.ReceivedAt.IsZero() {
					lastSeen = rec.ReceivedAt.UnixNano()
				}
				if _, err := tx.ExecContext(ctx, `UPDATE workers SET state = CASE state WHEN 'draining' THEN state ELSE 'unknown' END,
					last_heartbeat_at = MAX(last_heartbeat_at, ?), updated_at = ? WHERE reservation_id = ?`, lastSeen, ts, l.reservationID); err != nil {
					return err
				}
			}
			if l.state == StateActive {
				args := []any{ts, l.reservationID}
				if err := execAll(ctx, tx,
					statement{`UPDATE reservations SET state = 'unknown', updated_at = ? WHERE id = ?`, args},
					statement{`UPDATE assignments SET state = 'unknown', updated_at = ? WHERE reservation_id = ?`, args},
				); err != nil {
					return err
				}
			}
			if l.lifecycle == LifecycleHeartbeat && l.slotKind == scorer.UnfretMacSlot {
				rec, freshness := cache.Get(l.host)
				if macSlotVacant(rec, freshness, l.leaseID, fromNanos(*l.expiresAt)) {
					if err := setReleased(ctx, tx, l.reservationID, now); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
}

const RunnerUpdate = "runner-update"

const replaceDrain = "excluded.reason <> '" + RunnerUpdate + "'"
const releaseDrain = "(?2 = '' OR reason = ?2)"

func (s *Store) Drain(ctx context.Context, host, reason string, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO host_drains (host, reason, drained_at) VALUES (?, ?, ?)
		ON CONFLICT (host) DO UPDATE SET reason = excluded.reason
		WHERE `+replaceDrain, host, reason, now.UnixNano())
	return err
}

func (s *Store) Undrain(ctx context.Context, host, reason string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM host_drains WHERE host = ?1 AND `+releaseDrain, host, reason)
	return err
}

func (s *Store) LatestDecisionID(ctx context.Context) (int64, error) {
	var id int64
	err := s.ro.QueryRowContext(ctx, "SELECT COALESCE(MAX(id),0) FROM placement_decisions").Scan(&id)
	return id, err
}

type DecisionFilter struct {
	AfterID      int64
	Host         string
	WorkloadKind string
	// Limit returns only the newest records when it is positive.
	Limit int
}

func (s *Store) Decisions(ctx context.Context, f DecisionFilter) ([]DecisionRecord, error) {
	out := []DecisionRecord{}
	err := s.EachDecision(ctx, f, func(d DecisionRecord) error {
		out = append(out, d)
		return nil
	})
	return out, err
}

// EachDecision calls each for every matching record, newest first, on a read-only WAL connection.
func (s *Store) EachDecision(ctx context.Context, f DecisionFilter, each func(DecisionRecord) error) error {
	limit := -1
	if f.Limit > 0 {
		limit = f.Limit
	}
	return queryEach(ctx, s.ro, func(rows *sql.Rows) (DecisionRecord, error) {
		var (
			d          DecisionRecord
			candidates string
			createdAt  int64
		)
		err := rows.Scan(&d.ID, &d.ReservationID, &d.WorkloadKind, &d.SelectedHost, &d.Outcome, &d.EffectivePriority, &d.Score, &candidates, &d.Reason, &createdAt)
		d.Candidates, d.CreatedAt = json.RawMessage(candidates), fromNanos(createdAt)
		return d, err
	}, each, `SELECT id, reservation_id, workload_kind, selected_host, outcome, effective_priority, score, candidates_json, reason, created_at
		FROM placement_decisions
		WHERE id > ?4 AND (?1 = '' OR selected_host = ?1) AND (?2 = '' OR workload_kind = ?2)
		ORDER BY id DESC LIMIT ?3`, f.Host, f.WorkloadKind, limit, f.AfterID)
}
