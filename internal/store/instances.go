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
	}, `SELECT replace(r.id,'_','-'), CASE WHEN r.state='unknown' THEN 'unknown' ELSE 'running' END,
 COALESCE(json_extract(r.request_hash,'$.metadata'),'{}'),r.host,r.worker_id FROM reservations r
 WHERE r.workload_kind='unfret-linux' AND r.state IN ('granted','active','unknown')
 AND (?1='' OR replace(r.id,'_','-')=?1)`, id)
}

func (s *Store) CancelInstance(ctx context.Context, id string, now time.Time) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		r, err := loadReservation(ctx, tx, id)
		if err != nil {
			return err
		}
		if r.WorkloadKind != "unfret-linux" {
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

func (s *Store) ObserveSandboxes(ctx context.Context, report telemetry.HostReport, now time.Time) ([]string, error) {
	var orphans []string
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		for _, box := range report.Sandboxes {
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
		return nil
	})
	return orphans, err
}
