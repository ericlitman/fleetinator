package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ericlitman/fleetinator/internal/allocator"
	"github.com/ericlitman/fleetinator/internal/scorer"
	"github.com/ericlitman/fleetinator/internal/telemetry"
	"github.com/google/uuid"
)

const ciPriority = 3

type CIRunner struct {
	telemetry.WorkerIdentity
	ReservationID  string      `json:"reservationId"`
	WorkerState    WorkerState `json:"workerState,omitempty"`
	ScaleSetName   string      `json:"scaleSetName"`
	ScaleSetID     int         `json:"scaleSetId"`
	State          string      `json:"state"`
	GitHubRunnerID int         `json:"githubRunnerId,omitempty"`
	RunnerName     string      `json:"runnerName,omitempty"`
	CIJob
}

type CIJob struct {
	WorkflowRunID  int64  `json:"workflowRunId,omitempty"`
	Repository     string `json:"repository,omitempty"`
	JobID          string `json:"jobId,omitempty"`
	JobDisplayName string `json:"jobDisplayName,omitempty"`
	EventName      string `json:"eventName,omitempty"`
}

type CIRequest struct {
	ScaleSetName string
	ScaleSetID   int
	Resources    scorer.ResourceVector
	Decision     scorer.Decision
}

type ciReservation struct {
	ReservationRequest
	ScaleSetName string `json:"scaleSetName"`
	ScaleSetID   int    `json:"scaleSetId"`
}

type CIPlan struct {
	Queue          []allocator.Placement
	Withdraw       map[string]CIRunner
	Offers         []CIRequest
	UnfilledProbes []allocator.Request
}

// OfferCI applies the queue and scale set decisions against the same fleet snapshot.
func (s *Store) OfferCI(ctx context.Context, now time.Time, fleet Fleet, plan func([]CIRunner, []scorer.Host, []allocator.Request) CIPlan) ([]CIRunner, error) {
	var current []CIRunner
	var probes []allocator.Request
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		requests, pending, err := readPending(ctx, tx)
		if err != nil {
			return err
		}
		hosts, err := occupiedFleet(ctx, tx, fleet)
		if err != nil {
			return err
		}
		rows, err := ciRunners(ctx, tx)
		if err != nil {
			return err
		}
		p := plan(rows, hosts, requests)
		probes = p.UnfilledProbes
		if len(p.Withdraw)+len(p.Queue)+len(p.Offers) == 0 {
			current = rows
			return nil
		}
		for _, r := range p.Withdraw {
			if err := releaseWorker(ctx, tx, r.WorkerID, WorkerExited, "withdrawn CI offer", now); err != nil {
				return err
			}
		}
		boots := make(map[string]string)
		for _, h := range hosts {
			if h.Report != nil {
				boots[h.Config.Host] = h.Report.BootID
			}
		}
		for _, q := range p.Queue {
			if err := persist(ctx, tx, q, pending[q.Request.ID].lifecycle, boots[q.Decision.Host], now); err != nil {
				return err
			}
		}
		for _, offer := range p.Offers {
			req, err := (ReservationRequest{
				IdempotencyKey: fmt.Sprintf("ci:%d:%s", offer.ScaleSetID, uuid.NewString()),
				BasePriority:   ciPriority, ResourceVector: offer.Resources,
			}).Normalize()
			if err != nil {
				return err
			}
			data, err := json.Marshal(ciReservation{req, offer.ScaleSetName, offer.ScaleSetID})
			if err != nil {
				return err
			}
			r := allocator.Request{ID: newID("rsv"), BasePriority: req.BasePriority, CreatedAt: now, Resources: req.ResourceVector}
			if err := insertReservation(ctx, tx, r.ID, req, data, now.UnixNano()); err != nil {
				return err
			}
			placement := allocator.Placement{Request: r, EffectivePriority: float64(r.BasePriority), Decision: offer.Decision}
			if err := persist(ctx, tx, placement, req.Lifecycle, boots[offer.Decision.Host], now); err != nil {
				return err
			}
		}
		current, err = ciRunners(ctx, tx)
		return err
	})
	if err == nil {
		s.unfilledProbes.Store(&probes)
	}
	return current, err
}

func (s *Store) CIRunners(ctx context.Context) ([]CIRunner, error) {
	return ciRunners(ctx, s.db)
}

func ciRunners(ctx context.Context, q querier) ([]CIRunner, error) {
	return queryAll(ctx, q, func(rows *sql.Rows) (r CIRunner, err error) {
		return r, rows.Scan(&r.WorkerID, &r.Host, &r.BootID, &r.SlotIndex, &r.LeaseID, &r.ReservationID, &r.WorkerState, &r.ScaleSetName, &r.ScaleSetID,
			&r.State, &r.GitHubRunnerID, &r.RunnerName, &r.WorkflowRunID, &r.Repository, &r.JobID, &r.JobDisplayName, &r.EventName)
	}, `SELECT w.id,w.host,w.boot_id,w.slot_index,r.lease_id,r.id,w.state,c.scale_set_name,c.scale_set_id,
		c.state,c.github_runner_id,c.runner_name,c.workflow_run_id,c.repository,c.job_id,c.job_display_name,c.event_name
		FROM ci_runners c JOIN workers w ON w.id=c.worker_id JOIN reservations r ON r.id=w.reservation_id WHERE c.state <> 'done'
		UNION ALL
		SELECT '','','',0,'',id,'',json_extract(request_hash,'$.scaleSetName'),json_extract(request_hash,'$.scaleSetId'),
		'pending',0,'',0,'','','','' FROM reservations WHERE state='pending' AND json_extract(request_hash,'$.scaleSetId') IS NOT NULL`)
}

func changed(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrConflict
	}
	return err
}

func (s *Store) CancelPendingReservation(ctx context.Context, id string, now time.Time) error {
	return changed(s.db.ExecContext(ctx, `UPDATE reservations SET state='released',updated_at=? WHERE id=? AND state='pending'
		AND json_extract(request_hash,'$.scaleSetId') IS NOT NULL`, now.UnixNano(), id))
}

// TransitionCI changes only the observed generation and launch state.
func (s *Store) TransitionCI(ctx context.Context, r CIRunner, state string, now time.Time) error {
	return changed(s.db.ExecContext(ctx, `UPDATE ci_runners SET state=?,github_runner_id=?,updated_at=? WHERE worker_id=? AND state=?
		AND (?1 <> 'issuing' OR EXISTS (SELECT 1 FROM workers w WHERE w.id=worker_id AND w.state='starting'
			AND NOT EXISTS (SELECT 1 FROM host_drains WHERE host=w.host)))`,
		state, r.GitHubRunnerID, now.UnixNano(), r.WorkerID, r.State))
}

func (s *Store) ReleaseCI(ctx context.Context, r CIRunner, reason string, now time.Time) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := changed(tx.ExecContext(ctx, `UPDATE ci_runners SET state='reaping' WHERE worker_id=? AND state=? AND state IN ('offered','issuing','starting')`, r.WorkerID, r.State)); err != nil {
			return err
		}
		return releaseWorker(ctx, tx, r.WorkerID, WorkerExited, reason, now)
	})
}

// WithdrawCI releases unlaunched offers and cancels queued requests, except those that keep selects.
func (s *Store) WithdrawCI(ctx context.Context, keep func(CIRunner) bool, now time.Time) error {
	rows, err := s.CIRunners(ctx)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if keep(r) {
			continue
		}
		switch r.State {
		case "pending":
			err = s.CancelPendingReservation(ctx, r.ReservationID, now)
		case "offered", "issuing":
			err = s.ReleaseCI(ctx, r, "scale set has no session", now)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) HasUnackedExits(ctx context.Context, setID int, before time.Time) (bool, error) {
	var waiting bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ci_runners
		WHERE scale_set_id=? AND state IN ('exited','exitedPendingAck') AND exited_at < ?)`, setID, before.UnixNano()).Scan(&waiting)
	return waiting, err
}

func (s *Store) AckExits(ctx context.Context, setID int, before time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE ci_runners SET state=CASE state WHEN 'exited' THEN 'retired' ELSE 'done' END
		WHERE scale_set_id=? AND state IN ('exited','exitedPendingAck') AND exited_at < ?`, setID, before.UnixNano())
	return err
}

func observe(ctx context.Context, tx *sql.Tx, id string, running bool, now time.Time) error {
	ts := now.UnixNano()
	return execAll(ctx, tx,
		statement{`UPDATE workers SET state=CASE WHEN state='draining' THEN state WHEN ? OR state='running' THEN 'running' ELSE 'starting' END,
			last_heartbeat_at=?,updated_at=? WHERE id=? AND state IN ('starting','running','unknown','draining')`, []any{running, ts, ts, id}},
		statement{`UPDATE assignments SET state='active',updated_at=? WHERE worker_id=? AND state='unknown'`, []any{ts, id}},
		statement{`UPDATE reservations SET state=CASE WHEN ? OR state='active' THEN 'active' ELSE 'granted' END,
			updated_at=? WHERE worker_id=? AND state IN ('granted','active','unknown')`, []any{running, ts, id}},
	)
}

func (s *Store) MarkWorkerRunning(ctx context.Context, r CIRunner, now time.Time) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := changed(tx.ExecContext(ctx, `UPDATE ci_runners SET state='running',updated_at=? WHERE worker_id=? AND state IN ('starting','running','reaping')`, now.UnixNano(), r.WorkerID)); err != nil {
			return err
		}
		return observe(ctx, tx, r.WorkerID, true, now)
	})
}

func (s *Store) ObserveCI(ctx context.Context, report telemetry.HostReport, now time.Time) error {
	if len(report.Workers) == 0 {
		return nil
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		for _, w := range report.Workers {
			if w.Host != report.Host || w.BootID != report.BootID || w.InvocationID == "" || (w.State != "running" && w.State != "idle") {
				continue
			}
			var running bool
			err := tx.QueryRowContext(ctx, `UPDATE ci_runners SET state=CASE WHEN ? THEN 'running' ELSE state END,updated_at=?
				WHERE state IN ('starting','running') AND worker_id IN (
					SELECT w.id FROM workers w JOIN reservations r ON w.reservation_id=r.id
					WHERE w.id=? AND w.host=? AND w.boot_id=? AND w.slot_index=? AND r.lease_id=?)
				RETURNING state='running'`, w.State == "running", now.UnixNano(), w.WorkerID, w.Host, w.BootID, w.SlotIndex, w.LeaseID).Scan(&running)
			if err == sql.ErrNoRows {
				continue
			}
			if err != nil {
				return err
			}
			if err := observe(ctx, tx, w.WorkerID, running, now); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) RecordCIJob(ctx context.Context, setID, runnerID int, name string, job CIJob, completed bool, now time.Time) error {
	if runnerID == 0 && name == "" {
		return nil
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		var id string
		err := tx.QueryRowContext(ctx, `UPDATE ci_runners SET
			state=CASE WHEN ?1 AND exited_at IS NOT NULL THEN 'done' WHEN ?1 THEN 'cleaning' ELSE 'running' END,
			workflow_run_id=?2,repository=?3,job_id=?4,job_display_name=?5,event_name=?6,updated_at=?7
			WHERE scale_set_id=?8 AND (?9=0 OR github_runner_id=?9) AND (?10='' OR runner_name=?10)
			AND (state IN ('starting','running','reaping') OR (?1 AND state IN ('exited','exitedPendingAck','retired')))
			RETURNING worker_id`, completed, job.WorkflowRunID, job.Repository, job.JobID, job.JobDisplayName, job.EventName, now.UnixNano(), setID, runnerID, name).Scan(&id)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		return observe(ctx, tx, id, true, now)
	})
}

func (s *Store) CheckReap(ctx context.Context, r CIRunner) error {
	var eligible bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM ci_runners c JOIN workers w ON w.id=c.worker_id
		WHERE c.worker_id=? AND c.state=? AND c.github_runner_id=? AND w.state='starting')`, r.WorkerID, r.State, r.GitHubRunnerID).Scan(&eligible)
	if err == nil && !eligible {
		return ErrConflict
	}
	return err
}
