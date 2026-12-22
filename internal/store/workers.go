package store

import "time"

func ts(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func parseTS(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

func nullTS(s string) *time.Time {
	if s == "" {
		return nil
	}
	t := parseTS(s)
	if t.IsZero() {
		return nil
	}
	return &t
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (d *DB) UpsertWorker(w Worker) error {
	_, err := d.db.Exec(`INSERT INTO workers (id, address, slots, status, registered_at, last_heartbeat_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET address=excluded.address, slots=excluded.slots, status=excluded.status,
			registered_at=excluded.registered_at, last_heartbeat_at=excluded.last_heartbeat_at`,
		w.ID, w.Address, w.Slots, w.Status, ts(w.RegisteredAt), ts(w.LastHeartbeatAt))
	return err
}

func (d *DB) SetWorkerStatus(id, status string, lastHB time.Time) error {
	_, err := d.db.Exec(`UPDATE workers SET status=?, last_heartbeat_at=? WHERE id=?`, status, ts(lastHB), id)
	return err
}

func (d *DB) TouchWorkerHeartbeat(id string, t time.Time) error {
	_, err := d.db.Exec(`UPDATE workers SET last_heartbeat_at=?, status=? WHERE id=?`, ts(t), WorkerActive, id)
	return err
}

func (d *DB) ListWorkers() ([]Worker, error) {
	rows, err := d.db.Query(`SELECT id, address, slots, status, registered_at, last_heartbeat_at FROM workers ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Worker
	for rows.Next() {
		var w Worker
		var reg, hb string
		if err := rows.Scan(&w.ID, &w.Address, &w.Slots, &w.Status, &reg, &hb); err != nil {
			return nil, err
		}
		w.RegisteredAt = parseTS(reg)
		w.LastHeartbeatAt = parseTS(hb)
		out = append(out, w)
	}
	return out, rows.Err()
}
