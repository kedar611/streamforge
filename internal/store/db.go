package store

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"
)

// DB wraps the SQLite metadata database.
type DB struct {
	db *sql.DB
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS workers (
  id TEXT PRIMARY KEY,
  address TEXT NOT NULL,
  slots INTEGER NOT NULL,
  status TEXT NOT NULL,
  registered_at TEXT NOT NULL,
  last_heartbeat_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  spec_json TEXT NOT NULL,
  graph_hash TEXT NOT NULL,
  state TEXT NOT NULL,
  attempt INTEGER NOT NULL DEFAULT 0,
  parallelism INTEGER NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  finished_at TEXT,
  error TEXT NOT NULL DEFAULT '',
  active_checkpoint INTEGER NOT NULL DEFAULT 0,
  exhausted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS attempts (
  job_id TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  state TEXT NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  started_at TEXT,
  ended_at TEXT,
  PRIMARY KEY (job_id, attempt)
);
CREATE TABLE IF NOT EXISTS task_assignments (
  job_id TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  task_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  task_kind TEXT NOT NULL,
  worker_id TEXT NOT NULL,
  task_index INTEGER NOT NULL,
  PRIMARY KEY (job_id, attempt, task_id)
);
CREATE TABLE IF NOT EXISTS checkpoints (
  job_id TEXT NOT NULL,
  checkpoint_id INTEGER NOT NULL,
  attempt INTEGER NOT NULL,
  status TEXT NOT NULL,
  trigger TEXT NOT NULL,
  started_at TEXT NOT NULL,
  completed_at TEXT,
  duration_ms INTEGER NOT NULL DEFAULT 0,
  align_ms INTEGER NOT NULL DEFAULT 0,
  snapshot_ms INTEGER NOT NULL DEFAULT 0,
  state_bytes INTEGER NOT NULL DEFAULT 0,
  records_committed INTEGER NOT NULL DEFAULT 0,
  manifest_path TEXT NOT NULL DEFAULT '',
  error TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (job_id, checkpoint_id)
);
CREATE TABLE IF NOT EXISTS recovery_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  failed_attempt INTEGER NOT NULL,
  new_attempt INTEGER NOT NULL,
  reason TEXT NOT NULL,
  restore_checkpoint INTEGER NOT NULL DEFAULT 0,
  started_at TEXT NOT NULL,
  completed_at TEXT,
  duration_ms INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS metrics_samples (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  ts TEXT NOT NULL,
  events_read INTEGER NOT NULL DEFAULT 0,
  events_processed INTEGER NOT NULL DEFAULT 0,
  events_out INTEGER NOT NULL DEFAULT 0,
  late_accepted INTEGER NOT NULL DEFAULT 0,
  late_rejected INTEGER NOT NULL DEFAULT 0,
  rejected INTEGER NOT NULL DEFAULT 0,
  queue_records INTEGER NOT NULL DEFAULT 0,
  queue_bytes INTEGER NOT NULL DEFAULT 0,
  state_bytes INTEGER NOT NULL DEFAULT 0,
  watermark_ms INTEGER NOT NULL DEFAULT 0,
  committed_records INTEGER NOT NULL DEFAULT 0,
  rate REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS committed_chunks (
  job_id TEXT NOT NULL,
  checkpoint_id INTEGER NOT NULL,
  task_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  path TEXT NOT NULL,
  records INTEGER NOT NULL DEFAULT 0,
  bytes INTEGER NOT NULL DEFAULT 0,
  sha256 TEXT NOT NULL,
  PRIMARY KEY (job_id, checkpoint_id, path)
);
`

// Open opens (creating if needed) the SQLite metadata database.
func Open(path string) (*DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir db dir: %w", err)
	}
	dsn := "file:" + filepath.ToSlash(path) + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	sqlDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	sqlDB.SetMaxOpenConns(1)
	if _, err := sqlDB.Exec(schemaSQL); err != nil {
		sqlDB.Close()
		return nil, fmt.Errorf("migrate schema: %w", err)
	}
	return &DB{db: sqlDB}, nil
}

// Close closes the database.
func (d *DB) Close() error { return d.db.Close() }
