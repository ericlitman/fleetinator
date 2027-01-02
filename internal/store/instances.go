package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/ericlitman/fleetinator/internal/telemetry"
)

type Instance struct {
	ID       string          `json:"id"`
	Status   string          `json:"status"`
	Metadata json.RawMessage `json:"metadata"`
	Host     string          `json:"-"`
	WorkerID string          `json:"-"`
}

func (s *Store) Instances(ctx context.Context, id string) ([]Instance, error) {
	return queryAll(ctx, s.db, func(rows *sql.Rows) (i Instance, err error) {
		var metadata string
		err = rows.Scan(&i.ID, &i.Status, &metadata, &i.Host, &i.WorkerID)
		i.Metadata = json.RawMessage(metadata)
		return i, err
	}, `SELECT replace(r.id,'_','-'), CASE r.state WHEN 'granted' THEN 'starting' WHEN 'active' THEN 'running' ELSE r.state END,
 COALESCE(json_extract(r.request_hash,'$.metadata'),'{}'),r.host,r.worker_id FROM reservations r
 WHERE r.workload_kind='unfret-linux' AND r.slot_kind='unfret-linux' AND r.worker_id IS NOT NULL
 AND r.state IN ('granted','active','unknown') AND (?1='' OR replace(r.id,'_','-')=?1)`, id)
}

func (s *Store) MarkInstanceRunning(ctx context.Context, workerID string, now time.Time) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := changed(tx.ExecContext(ctx, `UPDATE workers SET updated_at=? WHERE id=? AND state IN ('starting','running','unknown','draining')`, now.UnixNano(), workerID)); err != nil {
			return err
		}
		return observe(ctx, tx, workerID, true, now)
	})
}

// ReleasePendingInstances releases the queued creates of an earlier server process, whose callers are gone.
func (s *Store) ReleasePendingInstances(ctx context.Context, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE reservations SET state='released',updated_at=? WHERE state='pending'
		AND workload_kind='unfret-linux' AND slot_kind='unfret-linux'`, now.UnixNano())
	return err
}

func (s *Store) CancelInstance(ctx context.Context, id string, now time.Time) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		r, err := loadReservation(ctx, tx, id)
		if err != nil {
			return err
		}
		if r.WorkloadKind != "unfret-linux" || r.SlotKind != "unfret-linux" {
			return ErrConflict
		}
		if r.State == StatePending {
			return setReleased(ctx, tx, id, now)
		}
		if r.WorkerID != "" {
			return releaseWorker(ctx, tx, r.WorkerID, WorkerExited, "sandbox creation canceled", now)
		}
		return nil
	})
}

// ObserveSandboxes renews the workers of the reported sandboxes and returns the reported sandboxes that have no live worker.
// A ready host samples each report after the server received the previous one, so a worker last updated before previousReport whose sandbox is absent has lost it. Creating reports whether the create call with an idempotency key is still running.
func (s *Store) ObserveSandboxes(ctx context.Context, report telemetry.HostReport, previousReport time.Time, creating func(idempotencyKey string) bool, now time.Time) ([]string, error) {
	if report.BootID == "" {
		return nil, nil
	}
	var orphans []string
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		reported := make(map[string]bool)
		for _, box := range report.Sandboxes {
			reported[box.WorkerID] = true
			var live bool
			err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workers w JOIN reservations r ON w.id=r.worker_id
    WHERE replace(r.id,'_','-')=? AND w.host=? AND w.boot_id=? AND w.id=? AND w.slot_index=? AND r.lease_id=?
    AND w.slot_kind='unfret-linux' AND w.state IN ('starting','running','draining','unknown'))`,
				box.ID, report.Host, report.BootID, box.WorkerID, box.SlotIndex, box.LeaseID).Scan(&live)
			if err != nil {
				return err
			}
			if !live {
				orphans = append(orphans, box.ID)
				continue
			}
			if err := observe(ctx, tx, box.WorkerID, true, now); err != nil {
				return err
			}
		}
		if !report.RunscReady || previousReport.IsZero() {
			return nil
		}
		type sandbox struct{ workerID, key string }
		stale, err := queryAll(ctx, tx, func(rows *sql.Rows) (b sandbox, err error) {
			return b, rows.Scan(&b.workerID, &b.key)
		}, `SELECT w.id,r.idempotency_key FROM workers w JOIN reservations r ON w.id=r.worker_id
			WHERE w.host=? AND w.boot_id=? AND w.slot_kind='unfret-linux' AND r.workload_kind='unfret-linux'
			AND w.state IN ('starting','running','draining','unknown') AND w.updated_at < ?`, report.Host, report.BootID, previousReport.UnixNano())
		if err != nil {
			return err
		}
		for _, b := range stale {
			if reported[b.workerID] || creating(b.key) {
				continue
			}
			if err := releaseWorker(ctx, tx, b.workerID, WorkerExited, "sandbox absent from host telemetry", now); err != nil {
				return err
			}
		}
		return nil
	})
	return orphans, err
}
