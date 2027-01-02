package telemetry

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type T3Report struct {
	SampledAt     time.Time    `json:"sampledAt"`
	EnvironmentID string       `json:"environmentId"`
	Projects      []T3Project  `json:"projects"`
	Links         []T3Link     `json:"links,omitempty"`
	RunProofs     []T3RunProof `json:"runProofs,omitempty"`
	Error         string       `json:"error,omitempty"`
	threads       map[string]SlotHolder
}

type T3Project struct {
	WorkspaceRoot string `json:"workspaceRoot"`
	CanonicalKey  string `json:"canonicalKey"`
}

type T3Link struct {
	EnvironmentID string    `json:"environmentId"`
	Access        string    `json:"access"`
	ExpiresAt     time.Time `json:"expiresAt"`
}

type T3RunCheck struct {
	ReservationID  string `json:"reservationId"`
	BatchRunID     string `json:"batchRunId"`
	BatchKey       string `json:"batchKey"`
	DeliveryKey    string `json:"deliveryKey"`
	ControllerHost string `json:"controllerHost"`
}

type T3RunProof struct {
	ReservationID string   `json:"reservationId"`
	BatchRunID    string   `json:"batchRunId"`
	DeliveryKey   string   `json:"deliveryKey"`
	Ended         bool     `json:"ended"`
	DeliveryRunID string   `json:"deliveryRunId,omitempty"`
	ActiveRunIDs  []string `json:"activeRunIds,omitempty"`
}

type gitOrigin struct {
	config  string
	modTime time.Time
	size    int64
	key     string
}

type T3Probe struct {
	origins map[string]gitOrigin
}

func (p *T3Probe) Sample(ctx context.Context, holders []SlotHolder, checks []T3RunCheck) *T3Report {
	rep := &T3Report{SampledAt: time.Now().UTC(), threads: make(map[string]SlotHolder)}
	if err := p.read(ctx, rep, holders, checks); err != nil {
		rep.Error = err.Error()
	}
	return rep
}

func (p *T3Probe) read(ctx context.Context, rep *T3Report, holders []SlotHolder, checks []T3RunCheck) error {
	home := os.Getenv("T3CODE_HOME")
	if home == "" {
		dir, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		home = filepath.Join(dir, ".t3")
	}
	dir := filepath.Join(home, "userdata")
	id, err := os.ReadFile(filepath.Join(dir, "environment-id"))
	if err != nil {
		return err
	}
	rep.EnvironmentID = strings.TrimSpace(string(id))
	if rep.EnvironmentID == "" {
		return errors.New("empty T3 environment ID")
	}
	uri := url.URL{Scheme: "file", Path: filepath.Join(dir, "statev2.sqlite"), RawQuery: "mode=ro&_pragma=busy_timeout(2000)&_pragma=query_only(1)"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	rows, err := db.QueryContext(ctx, "SELECT workspace_root FROM projection_projects WHERE deleted_at IS NULL")
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	origins := make(map[string]gitOrigin)
	for rows.Next() {
		var root string
		if err := rows.Scan(&root); err != nil {
			return err
		}
		origin := p.origin(ctx, root)
		origins[root] = origin
		if origin.key != "" {
			rep.Projects = append(rep.Projects, T3Project{WorkspaceRoot: root, CanonicalKey: origin.key})
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	p.origins = origins
	if err := rep.readLinks(ctx, db); err != nil {
		return err
	}
	for _, h := range holders {
		if h.ThreadID == "" || h.LeaseID != "" {
			continue
		}
		var env, run sql.NullString
		err := db.QueryRowContext(ctx, `SELECT json_extract(payload_json, '$.workflowRun.environmentId'), json_extract(payload_json, '$.workflowRun.runId')
			FROM orchestration_v2_projection_threads WHERE thread_id = ? AND deleted_at IS NULL`, h.ThreadID).Scan(&env, &run)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		rep.threads[h.ThreadID] = SlotHolder{WorkflowEnvironmentID: env.String, WorkflowRunID: run.String}
	}
	for _, check := range checks {
		proof, err := runProof(ctx, db, check)
		if err != nil {
			return err
		}
		rep.RunProofs = append(rep.RunProofs, proof)
	}
	return nil
}

func (r *T3Report) readLinks(ctx context.Context, db *sql.DB) error {
	var present bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='peer_environment_links')").Scan(&present); err != nil || !present {
		return err
	}
	rows, err := db.QueryContext(ctx, "SELECT environment_id, access, expires_at FROM peer_environment_links")
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var link T3Link
		var expiry string
		if err := rows.Scan(&link.EnvironmentID, &link.Access, &expiry); err != nil {
			return err
		}
		link.ExpiresAt, err = time.Parse(time.RFC3339Nano, expiry)
		if err != nil {
			return err
		}
		r.Links = append(r.Links, link)
	}
	return rows.Err()
}

func (p *T3Probe) origin(ctx context.Context, root string) gitOrigin {
	real, err := filepath.EvalSymlinks(root)
	if err != nil || !filepath.IsAbs(real) {
		return gitOrigin{}
	}
	gitDir := filepath.Join(real, ".git")
	info, err := os.Stat(gitDir)
	if err != nil {
		return gitOrigin{}
	}
	if !info.IsDir() {
		file, err := os.ReadFile(gitDir)
		if err != nil {
			return gitOrigin{}
		}
		gitDir = strings.TrimSpace(strings.TrimPrefix(string(file), "gitdir:"))
		if !filepath.IsAbs(gitDir) {
			gitDir = filepath.Join(real, gitDir)
		}
		if common, err := os.ReadFile(filepath.Join(gitDir, "commondir")); err == nil {
			path := strings.TrimSpace(string(common))
			if !filepath.IsAbs(path) {
				path = filepath.Join(gitDir, path)
			}
			gitDir = path
		}
	}
	config := filepath.Join(gitDir, "config")
	info, err = os.Stat(config)
	if err != nil {
		return gitOrigin{}
	}
	if old := p.origins[root]; old.config == config && old.modTime.Equal(info.ModTime()) && old.size == info.Size() {
		return old
	}
	origin := gitOrigin{config: config, modTime: info.ModTime(), size: info.Size()}
	top, err := exec.CommandContext(ctx, "git", "-C", real, "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return origin
	}
	checkout, err := filepath.EvalSymlinks(strings.TrimSpace(string(top)))
	if err != nil || checkout != real {
		return origin
	}
	remote, err := exec.CommandContext(ctx, "git", "-C", real, "remote", "get-url", "origin").Output()
	if err != nil {
		return origin
	}
	raw := strings.ToLower(strings.TrimSpace(string(remote)))
	raw = strings.Replace(raw, "git@github.com:", "ssh://git@github.com/", 1)
	u, err := url.Parse(raw)
	if err == nil && u.Hostname() == "github.com" {
		path := strings.TrimSuffix(strings.TrimSuffix(u.Path, "/"), ".git")
		if parts := strings.Split(path, "/"); len(parts) == 3 && parts[1] != "" && parts[2] != "" {
			origin.key = "github.com" + path
		}
	}
	return origin
}

func runProof(ctx context.Context, db *sql.DB, c T3RunCheck) (T3RunProof, error) {
	proof := T3RunProof{ReservationID: c.ReservationID, BatchRunID: c.BatchRunID, DeliveryKey: c.DeliveryKey}
	rows, err := db.QueryContext(ctx, `WITH RECURSIVE
		delivery AS (
			SELECT run_id, ended_at FROM workflow_runs
			WHERE workflow = 'ticket-delivery' AND idempotency_key = ?1
		),
		tree(run_id, ended_at) AS (
			SELECT run_id, ended_at FROM delivery
			UNION
			SELECT run_id, ended_at FROM workflow_runs WHERE parent_run_id = ?2 AND idempotency_key = ?1
			UNION
			SELECT r.run_id, r.ended_at FROM workflow_runs r JOIN tree ON r.parent_run_id = tree.run_id
		)
		SELECT COALESCE((SELECT run_id FROM delivery), ''),
			EXISTS(SELECT 1 FROM workflow_runs WHERE run_id = ?2 AND ended_at IS NOT NULL),
			tree.run_id
		FROM (SELECT 1) LEFT JOIN tree ON tree.ended_at IS NULL`, c.DeliveryKey, c.BatchRunID)
	if err != nil {
		return proof, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var batchEnded bool
		var active sql.NullString
		if err := rows.Scan(&proof.DeliveryRunID, &batchEnded, &active); err != nil {
			return proof, err
		}
		if active.Valid {
			proof.ActiveRunIDs = append(proof.ActiveRunIDs, active.String)
		}
		proof.Ended = (proof.DeliveryRunID != "" || batchEnded) && len(proof.ActiveRunIDs) == 0
	}
	return proof, rows.Err()
}
