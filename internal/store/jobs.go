package store

import (
	"database/sql"
	"errors"
	"time"
)

func (d *DB) CreateJob(j Job) error {
	_, err := d.db.Exec(`INSERT INTO jobs (id, name, spec_json, graph_hash, state, attempt, parallelism, created_at, updated_at, error, active_checkpoint, exhausted)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		j.ID, j.Name, j.SpecJSON, j.GraphHash, j.State, j.Attempt, j.Parallelism, ts(j.CreatedAt), ts(j.UpdatedAt), j.Error, j.ActiveCheckpoint, boolInt(j.Exhausted))
	return err
}

// UpdateJobRuntime persists mutable job fields (state, attempt, active checkpoint, exhausted).
func (d *DB) UpdateJobRuntime(id, state string, attempt uint64, activeCheckpoint uint64, exhausted bool, errMsg string, finishedAt *time.Time) error {
	var fin any
	if finishedAt != nil {
		fin = ts(*finishedAt)
	}
	_, err := d.db.Exec(`UPDATE jobs SET state=?, attempt=?, active_checkpoint=?, exhausted=?, error=?, finished_at=?, updated_at=? WHERE id=?`,
		state, attempt, activeCheckpoint, boolInt(exhausted), errMsg, fin, ts(time.Now()), id)
	return err
}

func (d *DB) GetJob(id string) (*Job, error) {
	row := d.db.QueryRow(`SELECT id, name, spec_json, graph_hash, state, attempt, parallelism, created_at, updated_at, finished_at, error, active_checkpoint, exhausted FROM jobs WHERE id=?`, id)
	var j Job
	var created, updated, finished string
	var exhausted int
	if err := row.Scan(&j.ID, &j.Name, &j.SpecJSON, &j.GraphHash, &j.State, &j.Attempt, &j.Parallelism, &created, &updated, &finished, &j.Error, &j.ActiveCheckpoint, &exhausted); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	j.CreatedAt = parseTS(created)
	j.UpdatedAt = parseTS(updated)
	j.FinishedAt = nullTS(finished)
	j.Exhausted = exhausted != 0
	return &j, nil
}

func (d *DB) ListJobs() ([]Job, error) {
	rows, err := d.db.Query(`SELECT id, name, spec_json, graph_hash, state, attempt, parallelism, created_at, updated_at, finished_at, error, active_checkpoint, exhausted FROM jobs ORDER BY created_at, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		var j Job
		var created, updated, finished string
		var exhausted int
		if err := rows.Scan(&j.ID, &j.Name, &j.SpecJSON, &j.GraphHash, &j.State, &j.Attempt, &j.Parallelism, &created, &updated, &finished, &j.Error, &j.ActiveCheckpoint, &exhausted); err != nil {
			return nil, err
		}
		j.CreatedAt = parseTS(created)
		j.UpdatedAt = parseTS(updated)
		j.FinishedAt = nullTS(finished)
		j.Exhausted = exhausted != 0
		out = append(out, j)
	}
	return out, rows.Err()
}

func (d *DB) UpsertAttempt(a Attempt) error {
	var started, ended any
	if a.StartedAt != nil {
		started = ts(*a.StartedAt)
	}
	if a.EndedAt != nil {
		ended = ts(*a.EndedAt)
	}
	_, err := d.db.Exec(`INSERT INTO attempts (job_id, attempt, state, reason, started_at, ended_at) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, attempt) DO UPDATE SET state=excluded.state, reason=excluded.reason,
			started_at=COALESCE(excluded.started_at, attempts.started_at), ended_at=excluded.ended_at`,
		a.JobID, a.Attempt, a.State, a.Reason, started, ended)
	return err
}

func (d *DB) EndAttempt(jobID string, attempt uint64, state, reason string, t time.Time) error {
	_, err := d.db.Exec(`UPDATE attempts SET state=?, reason=?, ended_at=? WHERE job_id=? AND attempt=?`, state, reason, ts(t), jobID, attempt)
	return err
}

// ReplaceAssignments stores the exact task placement for an attempt.
func (d *DB) ReplaceAssignments(jobID string, attempt uint64, list []TaskAssignment) error {
	tx, err := d.db.Begin()
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM task_assignments WHERE job_id=? AND attempt=?`, jobID, attempt); err != nil {
		tx.Rollback()
		return err
	}
	for _, a := range list {
		if _, err := tx.Exec(`INSERT INTO task_assignments (job_id, attempt, task_id, node_id, task_kind, worker_id, task_index) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			a.JobID, a.Attempt, a.TaskID, a.NodeID, a.TaskKind, a.WorkerID, a.TaskIndex); err != nil {
			tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func (d *DB) ListAssignments(jobID string, attempt uint64) ([]TaskAssignment, error) {
	rows, err := d.db.Query(`SELECT job_id, attempt, task_id, node_id, task_kind, worker_id, task_index FROM task_assignments WHERE job_id=? AND attempt=? ORDER BY task_id`, jobID, attempt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TaskAssignment
	for rows.Next() {
		var a TaskAssignment
		if err := rows.Scan(&a.JobID, &a.Attempt, &a.TaskID, &a.NodeID, &a.TaskKind, &a.WorkerID, &a.TaskIndex); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
