package store

import "time"

// InsertCheckpoint inserts or replaces a checkpoint history row.
func (d *DB) InsertCheckpoint(c CheckpointRecord) error {
	var completed any
	if c.CompletedAt != nil {
		completed = ts(*c.CompletedAt)
	}
	_, err := d.db.Exec(`INSERT INTO checkpoints (job_id, checkpoint_id, attempt, status, trigger, started_at, completed_at, duration_ms, align_ms, snapshot_ms, state_bytes, records_committed, manifest_path, error)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, checkpoint_id) DO UPDATE SET attempt=excluded.attempt, status=excluded.status, trigger=excluded.trigger,
			started_at=excluded.started_at, completed_at=excluded.completed_at, duration_ms=excluded.duration_ms, align_ms=excluded.align_ms,
			snapshot_ms=excluded.snapshot_ms, state_bytes=excluded.state_bytes, records_committed=excluded.records_committed,
			manifest_path=excluded.manifest_path, error=excluded.error`,
		c.JobID, c.CheckpointID, c.Attempt, c.Status, c.Trigger, ts(c.StartedAt), completed, c.DurationMs, c.AlignMs, c.SnapshotMs, c.StateBytes, c.RecordsCommitted, c.ManifestPath, c.Error)
	return err
}

func (d *DB) ListCheckpoints(jobID string) ([]CheckpointRecord, error) {
	rows, err := d.db.Query(`SELECT job_id, checkpoint_id, attempt, status, trigger, started_at, completed_at, duration_ms, align_ms, snapshot_ms, state_bytes, records_committed, manifest_path, error FROM checkpoints WHERE job_id=? ORDER BY checkpoint_id`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CheckpointRecord
	for rows.Next() {
		var c CheckpointRecord
		var started, completed string
		if err := rows.Scan(&c.JobID, &c.CheckpointID, &c.Attempt, &c.Status, &c.Trigger, &started, &completed, &c.DurationMs, &c.AlignMs, &c.SnapshotMs, &c.StateBytes, &c.RecordsCommitted, &c.ManifestPath, &c.Error); err != nil {
			return nil, err
		}
		c.StartedAt = parseTS(started)
		c.CompletedAt = nullTS(completed)
		out = append(out, c)
	}
	return out, rows.Err()
}

func (d *DB) MaxCheckpointID(jobID string) (uint64, error) {
	row := d.db.QueryRow(`SELECT COALESCE(MAX(checkpoint_id), 0) FROM checkpoints WHERE job_id=?`, jobID)
	var max uint64
	if err := row.Scan(&max); err != nil {
		return 0, err
	}
	return max, nil
}

// InsertRecovery records a recovery transition and returns its row ID.
func (d *DB) InsertRecovery(ev RecoveryEvent) (int64, error) {
	res, err := d.db.Exec(`INSERT INTO recovery_events (job_id, failed_attempt, new_attempt, reason, restore_checkpoint, started_at, duration_ms) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		ev.JobID, ev.FailedAttempt, ev.NewAttempt, ev.Reason, ev.RestoreCheckpoint, ts(ev.StartedAt), ev.DurationMs)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (d *DB) CompleteRecovery(id int64, completedAt time.Time, durationMs int64) error {
	_, err := d.db.Exec(`UPDATE recovery_events SET completed_at=?, duration_ms=? WHERE id=?`, ts(completedAt), durationMs, id)
	return err
}

func (d *DB) ListRecoveries(jobID string) ([]RecoveryEvent, error) {
	rows, err := d.db.Query(`SELECT id, job_id, failed_attempt, new_attempt, reason, restore_checkpoint, started_at, completed_at, duration_ms FROM recovery_events WHERE job_id=? ORDER BY id`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RecoveryEvent
	for rows.Next() {
		var ev RecoveryEvent
		var started, completed string
		if err := rows.Scan(&ev.ID, &ev.JobID, &ev.FailedAttempt, &ev.NewAttempt, &ev.Reason, &ev.RestoreCheckpoint, &started, &completed, &ev.DurationMs); err != nil {
			return nil, err
		}
		ev.StartedAt = parseTS(started)
		ev.CompletedAt = nullTS(completed)
		out = append(out, ev)
	}
	return out, rows.Err()
}
