// Package sink implements the checkpoint-committed file sink and the committed reader
// (Blueprint Pages 17 and 19). Only manifest-committed artifacts are externally visible.
package sink

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/state"
)

// Writer stages output records into an attempt-scoped chunk. At a checkpoint barrier
// Finalize fsyncs the chunk and atomically renames it into the checkpoint directory.
type Writer struct {
	store      *checkpoint.Store
	jobID      string
	attempt    uint64
	taskID     string
	stagingAbs string
	file       *os.File
	buf        *bufio.Writer
	records    atomic.Int64
}

func NewWriter(store *checkpoint.Store, jobID string, attempt uint64, taskID string) *Writer {
	return &Writer{
		store:      store,
		jobID:      jobID,
		attempt:    attempt,
		taskID:     taskID,
		stagingAbs: store.SinkStagingPath(jobID, attempt, taskID),
	}
}

func (w *Writer) ensureOpen() error {
	if w.file != nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(w.stagingAbs), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(w.stagingAbs, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	w.file = f
	w.buf = bufio.NewWriterSize(f, 64*1024)
	w.records.Store(0)
	return nil
}

// WriteRecord appends one output row to the staged chunk.
func (w *Writer) WriteRecord(rec core.OutputRecord) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := w.buf.Write(b); err != nil {
		return err
	}
	if err := w.buf.WriteByte('\n'); err != nil {
		return err
	}
	w.records.Add(1)
	return nil
}

// HasRecords reports whether the current interval staged any records.
func (w *Writer) HasRecords() bool { return w.records.Load() > 0 }

// PendingRecords returns the number of staged but uncommitted records.
func (w *Writer) PendingRecords() int64 { return w.records.Load() }

// Finalize makes the staged chunk durable for checkpointID and returns its metadata.
// It returns nil (and keeps staging idle) when no records were written in this interval.
func (w *Writer) Finalize(checkpointID uint64) (*checkpoint.ChunkInfo, error) {
	if w.records.Load() == 0 {
		return nil, nil
	}
	if err := w.buf.Flush(); err != nil {
		return nil, err
	}
	if err := w.file.Sync(); err != nil {
		return nil, err
	}
	if err := w.file.Close(); err != nil {
		return nil, err
	}
	w.file = nil
	w.buf = nil

	rel := w.store.SinkChunkRel(w.jobID, w.attempt, checkpointID, w.taskID)
	abs := w.store.Resolve(rel)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return nil, err
	}
	if err := os.Rename(w.stagingAbs, abs); err != nil {
		return nil, fmt.Errorf("finalize chunk %s: %w", rel, err)
	}
	_ = state.SyncDir(filepath.Dir(abs))
	size, sha, err := state.FileSHA256(abs)
	if err != nil {
		return nil, err
	}
	info := &checkpoint.ChunkInfo{
		TaskID:  w.taskID,
		Path:    rel,
		Records: w.records.Load(),
		Bytes:   size,
		SHA256:  sha,
	}
	w.records.Store(0)
	return info, nil
}

// Close closes an open staging file. Uncommitted staging chunks are never visible.
func (w *Writer) Close() error {
	if w.file == nil {
		return nil
	}
	_ = w.buf.Flush()
	err := w.file.Close()
	w.file = nil
	w.buf = nil
	return err
}
