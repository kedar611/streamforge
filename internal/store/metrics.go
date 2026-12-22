package store

func (d *DB) InsertMetricsSample(s MetricsSample) error {
	_, err := d.db.Exec(`INSERT INTO metrics_samples (job_id, ts, events_read, events_processed, events_out, late_accepted, late_rejected, rejected, queue_records, queue_bytes, state_bytes, watermark_ms, committed_records, rate)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		s.JobID, ts(s.TS), s.EventsRead, s.EventsProcessed, s.EventsOut, s.LateAccepted, s.LateRejected, s.Rejected, s.QueueRecords, s.QueueBytes, s.StateBytes, s.WatermarkMs, s.CommittedRecords, s.Rate)
	return err
}

func (d *DB) ListMetricsSamples(jobID string, limit int) ([]MetricsSample, error) {
	rows, err := d.db.Query(`SELECT id, job_id, ts, events_read, events_processed, events_out, late_accepted, late_rejected, rejected, queue_records, queue_bytes, state_bytes, watermark_ms, committed_records, rate
		FROM (SELECT * FROM metrics_samples WHERE job_id=? ORDER BY id DESC LIMIT ?) ORDER BY id ASC`, jobID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MetricsSample
	for rows.Next() {
		var s MetricsSample
		var t string
		if err := rows.Scan(&s.ID, &s.JobID, &t, &s.EventsRead, &s.EventsProcessed, &s.EventsOut, &s.LateAccepted, &s.LateRejected, &s.Rejected, &s.QueueRecords, &s.QueueBytes, &s.StateBytes, &s.WatermarkMs, &s.CommittedRecords, &s.Rate); err != nil {
			return nil, err
		}
		s.TS = parseTS(t)
		out = append(out, s)
	}
	return out, rows.Err()
}

func (d *DB) PruneMetricsSamples(jobID string, keep int) error {
	_, err := d.db.Exec(`DELETE FROM metrics_samples WHERE job_id=? AND id NOT IN (SELECT id FROM metrics_samples WHERE job_id=? ORDER BY id DESC LIMIT ?)`, jobID, jobID, keep)
	return err
}

func (d *DB) InsertCommittedChunks(jobID string, cp uint64, chunks []CommittedChunk) error {
	for _, c := range chunks {
		if _, err := d.db.Exec(`INSERT OR REPLACE INTO committed_chunks (job_id, checkpoint_id, task_id, kind, path, records, bytes, sha256) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			jobID, cp, c.TaskID, c.Kind, c.Path, c.Records, c.Bytes, c.SHA256); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) ListCommittedChunks(jobID string) ([]CommittedChunk, error) {
	rows, err := d.db.Query(`SELECT job_id, checkpoint_id, task_id, kind, path, records, bytes, sha256 FROM committed_chunks WHERE job_id=? ORDER BY checkpoint_id, path`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CommittedChunk
	for rows.Next() {
		var c CommittedChunk
		if err := rows.Scan(&c.JobID, &c.CheckpointID, &c.TaskID, &c.Kind, &c.Path, &c.Records, &c.Bytes, &c.SHA256); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// CommittedRecordsTotal sums committed chunk records for a job.
func (d *DB) CommittedRecordsTotal(jobID string) (int64, error) {
	row := d.db.QueryRow(`SELECT COALESCE(SUM(records), 0) FROM committed_chunks WHERE job_id=?`, jobID)
	var total int64
	if err := row.Scan(&total); err != nil {
		return 0, err
	}
	return total, nil
}
