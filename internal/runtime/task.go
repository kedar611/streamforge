package runtime

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/eventtime"
	"github.com/streamforge/streamforge/internal/metrics"
	"github.com/streamforge/streamforge/internal/operators"
	"github.com/streamforge/streamforge/internal/sink"
	"github.com/streamforge/streamforge/internal/source"
	"github.com/streamforge/streamforge/internal/state"
	"github.com/streamforge/streamforge/internal/transport"
)

type inMsg struct {
	env core.Envelope
	err error
}

type inputState struct {
	channelID   string
	fromTask    string
	port        int
	inputQueue  *transport.LocalChannel
	expectedSeq uint64
	lastWM      int64
	blocked     atomic.Bool
	barrierSeen atomic.Bool
	finished    atomic.Bool
	msgCh       chan inMsg
	stopPump    context.CancelFunc
}

type outputEdge struct {
	spec     *pb.OutputSpec
	channel  transport.Channel
	sequence uint64
	stream   string
}

type sourceCtrlMsg struct {
	checkpointID uint64
	final        bool
}

type taskInstance struct {
	exec *Executor
	job  *jobExecution
	spec *pb.TaskSpec

	jobID     string
	attempt   uint64
	taskID    string
	graphHash string

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	status   string
	failErr  error
	reported bool

	inputs  []*inputState
	outputs []*outputEdge
	emitter *taskEmitter

	backend *state.MemoryBackend
	store   *checkpoint.Store
	metrics *metrics.TaskMetrics

	taskWM    atomic.Int64
	lastOutWM atomic.Int64

	restoreMeta state.SnapshotMeta

	// source task fields
	src         *source.TaskSource
	srcTrackers []*eventtime.WatermarkTracker
	srcCtrl     chan sourceCtrlMsg
	incomplete  map[int]bool

	// operator task fields
	operator    core.Operator
	operatorCfg operators.Config

	// sink task fields
	writer    *sink.Writer
	sideKind  string
	slowDelay time.Duration

	// barrier alignment state (owned by the task goroutine)
	curCheckpoint uint64
	alignStart    time.Time
}

func (t *taskInstance) setStatus(s string) {
	t.mu.Lock()
	t.status = s
	t.mu.Unlock()
}

func (t *taskInstance) getStatus() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.status
}

func (t *taskInstance) getError() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failErr == nil {
		return ""
	}
	return t.failErr.Error()
}

// fail records the first fatal task error and cancels the task context.
func (t *taskInstance) fail(err error) {
	if err == nil {
		return
	}
	t.mu.Lock()
	if t.failErr == nil {
		t.failErr = err
	}
	t.mu.Unlock()
	if t.cancel != nil {
		t.cancel()
	}
}

func (t *taskInstance) fatalErr() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failErr
}

func (t *taskInstance) claimReport(failed bool, err error) (taskID string, attempt uint64, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.reported {
		return "", 0, false
	}
	t.reported = true
	if failed {
		t.status = StatusFailed
		if t.failErr == nil && err != nil {
			t.failErr = err
		}
	} else {
		t.status = StatusDone
	}
	return t.taskID, t.attempt, true
}

func (t *taskInstance) relPath(abs string) string {
	rel, err := filepath.Rel(t.store.DataDir, abs)
	if err != nil {
		return filepath.ToSlash(abs)
	}
	return filepath.ToSlash(rel)
}

// startInputPumps starts one prefetch goroutine per input channel. Each pump drains the
// bounded queue into msgCh (cap 1) so the mailbox can select over multiple inputs while
// preserving per-channel FIFO ordering.
func (t *taskInstance) startInputPumps() {
	for _, in := range t.inputs {
		in := in
		pctx, cancel := context.WithCancel(t.ctx)
		in.stopPump = cancel

		go func() {
			for {
				env, err := in.inputQueue.Receive(pctx)
				msg := inMsg{env: env, err: err}
				select {
				case in.msgCh <- msg:
				case <-pctx.Done():
					return
				}
				if err != nil {
					return
				}
			}
		}()
	}
}

func (t *taskInstance) stopInputPumps() {
	for _, in := range t.inputs {
		if in.stopPump != nil {
			in.stopPump()
		}
	}
}

func (t *taskInstance) allInputsFinished() bool {
	for _, in := range t.inputs {
		if !in.finished.Load() {
			return false
		}
	}
	return true
}

// validateEnvelope enforces attempt fencing, channel identity and strict sequence order.
func (t *taskInstance) validateEnvelope(in *inputState, env core.Envelope) error {
	if env.Attempt != t.attempt {
		return fmt.Errorf("stale attempt envelope %d on %s (current attempt %d)", env.Attempt, in.channelID, t.attempt)
	}
	if env.ChannelID != in.channelID {
		return fmt.Errorf("envelope channel %q does not match input channel %q", env.ChannelID, in.channelID)
	}
	if env.Sequence != in.expectedSeq {
		return fmt.Errorf("sequence gap on %s: got %d want %d", in.channelID, env.Sequence, in.expectedSeq)
	}
	in.expectedSeq++
	return nil
}

// ackCheckpoint sends a checkpoint acknowledgment through executor hooks.
func (t *taskInstance) ackCheckpoint(cp uint64, art state.Artifact, chunks []*pb.SinkChunk, offsets []*pb.SourceOffset, alignMs, snapMs int64) {
	ack := &pb.CheckpointAck{
		JobId:         t.jobID,
		Attempt:       t.attempt,
		CheckpointId:  cp,
		TaskId:        t.taskID,
		TaskKind:      t.spec.TaskKind,
		StateArtifact: &pb.Artifact{Path: t.relPath(art.Path), Size: art.Size, Sha256: art.SHA256, Records: int32(art.Records)},
		SinkChunks:    chunks,
		SourceOffsets: offsets,
		AlignMs:       alignMs,
		SnapshotMs:    snapMs,
	}
	t.metrics.Add("checkpoints_completed", 1)
	t.metrics.Set("last_checkpoint", int64(cp))
	t.exec.hooks.AckCheckpoint(ack)
}

var errAllInputsBlocked = errors.New("runtime: all inputs blocked without completing barrier alignment")
