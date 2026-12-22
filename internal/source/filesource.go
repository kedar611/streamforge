package source

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/graph"
)

// PartitionState is the replayable state of one source partition (Blueprint Page 15).
type PartitionState struct {
	Partition      int32  `json:"partition"`
	Path           string `json:"path"`
	NextOffset     int64  `json:"next_offset"`
	MaxEventTimeMs int64  `json:"max_event_time_ms"`
	Watermark      int64  `json:"watermark"`
	Finished       bool   `json:"finished"`
	PrefixSHA256   string `json:"prefix_sha256"`
}

// PartitionReader reads complete lines from one partition file and tracks exact
// byte offsets. Incomplete trailing lines are never consumed.
type PartitionReader struct {
	Spec      graph.SourceSpec
	Partition int32
	Path      string
	state     PartitionState
	file      *os.File
	partial   []byte
	hasher    hash.Hash
	readBuf   []byte
}

// NewPartitionReader opens <spec.Path>/<spec.Prefix>-<partition>.jsonl.
func NewPartitionReader(spec graph.SourceSpec, partition int32) (*PartitionReader, error) {
	path := filepath.Join(spec.Path, fmt.Sprintf("%s-%d.jsonl", spec.Prefix, partition))
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open source partition %s: %w", path, err)
	}
	return &PartitionReader{
		Spec:      spec,
		Partition: partition,
		Path:      path,
		state: PartitionState{
			Partition:      partition,
			Path:           path,
			MaxEventTimeMs: core.NoWatermark,
			Watermark:      core.NoWatermark,
		},
		file:    f,
		hasher:  sha256.New(),
		readBuf: make([]byte, 64*1024),
	}, nil
}

// Restore validates the consumed prefix and seeks to the saved next offset.
func (r *PartitionReader) Restore(st PartitionState) error {
	info, err := r.file.Stat()
	if err != nil {
		return fmt.Errorf("stat source partition %s: %w", r.Path, err)
	}
	if info.Size() < st.NextOffset {
		return fmt.Errorf("source partition %s truncated: size %d < saved offset %d", r.Path, info.Size(), st.NextOffset)
	}
	r.hasher = sha256.New()
	if st.NextOffset > 0 {
		if _, err := io.CopyN(r.hasher, r.file, st.NextOffset); err != nil {
			return fmt.Errorf("hash source prefix %s: %w", r.Path, err)
		}
	}
	if st.PrefixSHA256 != "" {
		if got := hex.EncodeToString(r.hasher.Sum(nil)); got != st.PrefixSHA256 {
			return fmt.Errorf("source partition %s changed since checkpoint: prefix digest mismatch", r.Path)
		}
	}
	if _, err := r.file.Seek(st.NextOffset, io.SeekStart); err != nil {
		return fmt.Errorf("seek source partition %s: %w", r.Path, err)
	}
	r.partial = nil
	st.Partition = r.Partition
	st.Path = r.Path
	r.state = st
	return nil
}

// State returns a copy of the partition state including the current prefix digest.
func (r *PartitionReader) State() PartitionState {
	st := r.state
	st.PrefixSHA256 = hex.EncodeToString(r.hasher.Sum(nil))
	return st
}

func (r *PartitionReader) UpdateProgress(maxEventTimeMs, watermark int64) {
	r.state.MaxEventTimeMs = maxEventTimeMs
	r.state.Watermark = watermark
}

func (r *PartitionReader) MarkFinished() {
	r.state.Finished = true
	r.state.Watermark = core.TerminalWatermark
}

func (r *PartitionReader) IsFinished() bool { return r.state.Finished }

// ReadLine returns the next complete line (including its trailing newline) and the
// byte offset where it started. ok=false means no complete line is currently available
// (EOF or only an incomplete trailing line remains). Incomplete trailing lines are not
// consumed: they are re-read when more bytes are appended.
func (r *PartitionReader) ReadLine() (line []byte, lineStart int64, ok bool, err error) {
	if r.state.Finished {
		return nil, 0, false, nil
	}
	for {
		if idx := bytes.IndexByte(r.partial, '\n'); idx >= 0 {
			line = append([]byte(nil), r.partial[:idx+1]...)
			r.partial = r.partial[idx+1:]
			lineStart = r.state.NextOffset
			r.state.NextOffset += int64(len(line))
			_, _ = r.hasher.Write(line)
			return line, lineStart, true, nil
		}
		n, readErr := r.file.Read(r.readBuf)
		if n > 0 {
			r.partial = append(r.partial, r.readBuf[:n]...)
			continue
		}
		if readErr != nil && readErr != io.EOF {
			return nil, 0, false, readErr
		}
		return nil, 0, false, nil
	}
}

// HasIncompleteTrailingLine reports whether bytes exist after the last consumed offset.
func (r *PartitionReader) HasIncompleteTrailingLine() bool {
	return len(r.partial) > 0
}

// Close closes the underlying file.
func (r *PartitionReader) Close() error {
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

// TaskSource owns the source partitions assigned to one source task instance:
// partition p is owned by task index p % parallelism.
type TaskSource struct {
	Spec        graph.SourceSpec
	TaskIndex   int
	Parallelism int
	Readers     []*PartitionReader
}

// NewTaskSource opens the partitions owned by the given task instance.
func NewTaskSource(spec graph.SourceSpec, taskIndex, parallelism int) (*TaskSource, error) {
	if parallelism <= 0 {
		parallelism = 1
	}
	ts := &TaskSource{Spec: spec, TaskIndex: taskIndex, Parallelism: parallelism}
	for p := 0; p < spec.Partitions; p++ {
		if p%parallelism != taskIndex {
			continue
		}
		pr, err := NewPartitionReader(spec, int32(p))
		if err != nil {
			ts.Close()
			return nil, err
		}
		ts.Readers = append(ts.Readers, pr)
	}
	return ts, nil
}

// Close closes all partition readers.
func (ts *TaskSource) Close() {
	for _, r := range ts.Readers {
		_ = r.Close()
	}
}
