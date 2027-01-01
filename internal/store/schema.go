//go:build unix

package store

const schema = `
CREATE TABLE IF NOT EXISTS reservations (
	id              TEXT PRIMARY KEY,
	idempotency_key TEXT NOT NULL UNIQUE,
	request_hash    TEXT NOT NULL,
	workload_kind   TEXT NOT NULL,
	base_priority   INTEGER NOT NULL CHECK (base_priority BETWEEN 1 AND 5),
	host            TEXT NOT NULL DEFAULT '',
	slot_kind       TEXT NOT NULL,
	slot_index      INTEGER NOT NULL DEFAULT 0,
	worker_id       TEXT REFERENCES workers(id),
	cpu_cores       REAL NOT NULL,
	mem_gb          REAL NOT NULL,
	sim_user        TEXT NOT NULL,
	needs_simulator INTEGER NOT NULL,
	worktree_path   TEXT NOT NULL,
	retained_host   TEXT NOT NULL,
	overflow        TEXT NOT NULL,
	state           TEXT NOT NULL CHECK (state IN ('pending', 'granted', 'active', 'unknown', 'released', 'failed', 'overflowed')),
	lease_id        TEXT NOT NULL DEFAULT '',
	expires_at      INTEGER,
	created_at      INTEGER NOT NULL,
	updated_at      INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS reservations_lease ON reservations(lease_id) WHERE lease_id <> '';
CREATE UNIQUE INDEX IF NOT EXISTS reservations_live_slot ON reservations(host, slot_kind, slot_index)
	WHERE slot_kind <> '' AND state IN ('granted', 'active', 'unknown');
CREATE INDEX IF NOT EXISTS reservations_open ON reservations(state) WHERE state IN ('pending', 'granted', 'active', 'unknown');

CREATE TABLE IF NOT EXISTS workers (
	id                TEXT PRIMARY KEY,
	host              TEXT NOT NULL,
	slot_kind         TEXT NOT NULL,
	slot_index        INTEGER NOT NULL,
	boot_id           TEXT NOT NULL,
	reservation_id    TEXT NOT NULL REFERENCES reservations(id),
	state             TEXT NOT NULL CHECK (state IN ('starting', 'running', 'draining', 'unknown', 'exited', 'force_released')),
	last_heartbeat_at INTEGER NOT NULL,
	created_at        INTEGER NOT NULL,
	updated_at        INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS workers_live_slot ON workers(host, slot_kind, slot_index)
	WHERE state IN ('starting', 'running', 'draining', 'unknown');

CREATE TABLE IF NOT EXISTS ci_runners (
	worker_id TEXT PRIMARY KEY REFERENCES workers(id),
	scale_set_name TEXT NOT NULL,
	scale_set_id INTEGER NOT NULL,
	state TEXT NOT NULL CHECK (state IN ('offered', 'issuing', 'starting', 'running', 'reaping', 'cleaning', 'exited', 'exitedPendingAck', 'retired', 'done')),
	github_runner_id INTEGER NOT NULL DEFAULT 0,
	runner_name TEXT NOT NULL UNIQUE,
	workflow_run_id INTEGER NOT NULL DEFAULT 0,
	repository TEXT NOT NULL DEFAULT '',
	job_id TEXT NOT NULL DEFAULT '',
	job_display_name TEXT NOT NULL DEFAULT '',
	event_name TEXT NOT NULL DEFAULT '',
	exited_at INTEGER,
	updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS ci_runners_open ON ci_runners(scale_set_id) WHERE state <> 'done';

CREATE TABLE IF NOT EXISTS assignments (
	id             TEXT PRIMARY KEY,
	reservation_id TEXT NOT NULL UNIQUE REFERENCES reservations(id),
	worker_id      TEXT REFERENCES workers(id),
	lease_id       TEXT NOT NULL,
	workload_kind  TEXT NOT NULL,
	host           TEXT NOT NULL,
	slot_kind      TEXT NOT NULL,
	slot_index     INTEGER NOT NULL,
	worktree_path  TEXT NOT NULL,
	lifecycle      TEXT NOT NULL CHECK (lifecycle IN ('worker-backed', 'heartbeat', 't3-run-verified')),
	state          TEXT NOT NULL CHECK (state IN ('active', 'unknown', 'released', 'overflowed')),
	expires_at     INTEGER,
	created_at     INTEGER NOT NULL,
	updated_at     INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS assignments_lease ON assignments(lease_id) WHERE lease_id <> '';

CREATE TABLE IF NOT EXISTS host_drains (
	host       TEXT PRIMARY KEY,
	reason     TEXT NOT NULL,
	drained_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS placement_decisions (
	id                 INTEGER PRIMARY KEY AUTOINCREMENT,
	reservation_id     TEXT NOT NULL REFERENCES reservations(id),
	workload_kind      TEXT NOT NULL,
	selected_host      TEXT NOT NULL,
	outcome            TEXT NOT NULL CHECK (outcome IN ('placed', 'queued', 'overflow_cloud', 'rejected', 'retained_host_unreachable', 'released')),
	effective_priority REAL NOT NULL,
	score              REAL NOT NULL,
	candidates_json    TEXT NOT NULL,
	reason             TEXT NOT NULL,
	created_at         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS placement_decisions_reservation ON placement_decisions(reservation_id);
`
