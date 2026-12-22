package runtime

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/streamforge/streamforge/internal/core"
)

// partitionKey formats a partition index as a state namespace key.
func partitionKey(p int32) string { return strconv.Itoa(int(p)) }

// encodeTaskMeta serializes the per-task snapshot metadata.
func encodeTaskMeta(tm taskSnapshotMeta) ([]byte, error) {
	return json.Marshal(tm)
}

// decodeTaskMeta parses the per-task snapshot metadata.
func decodeTaskMeta(extra []byte) (taskSnapshotMeta, error) {
	var tm taskSnapshotMeta
	if len(extra) == 0 {
		return tm, nil
	}
	if err := json.Unmarshal(extra, &tm); err != nil {
		return tm, err
	}
	return tm, nil
}

// applyRestoreMeta initializes input watermarks and operator state after a restore.
func (t *taskInstance) applyRestoreMeta() error {
	if len(t.restoreMeta.Extra) == 0 {
		t.lastOutWM.Store(core.NoWatermark)
		for _, in := range t.inputs {
			in.lastWM = core.NoWatermark
		}
		if t.operator != nil {
			return t.operator.Restore(nil)
		}
		return nil
	}
	tm, err := decodeTaskMeta(t.restoreMeta.Extra)
	if err != nil {
		return fmt.Errorf("decode task snapshot meta: %w", err)
	}
	t.lastOutWM.Store(tm.LastOutWM)
	for _, in := range t.inputs {
		if wm, ok := tm.InputWatermarks[in.channelID]; ok {
			in.lastWM = wm
		} else {
			in.lastWM = core.NoWatermark
		}
	}
	// Initialize the task-level watermark from restored input watermarks.
	vals := make([]int64, 0, len(t.inputs))
	for _, in := range t.inputs {
		vals = append(vals, in.lastWM)
	}
	if len(vals) > 0 {
		if wm := minInt64(vals); wm > core.NoWatermark {
			t.taskWM.Store(wm)
		}
	}
	if t.operator != nil {
		if err := t.operator.Restore(tm.Operator); err != nil {
			return fmt.Errorf("restore operator %s: %w", t.taskID, err)
		}
	}
	return nil
}

func minInt64(vals []int64) int64 {
	if len(vals) == 0 {
		return core.NoWatermark
	}
	m := vals[0]
	for _, v := range vals[1:] {
		if v < m {
			m = v
		}
	}
	return m
}

// buildTaskMeta captures input watermarks, outgoing watermark and operator metadata.
func (t *taskInstance) buildTaskMeta(opMeta []byte, sideKind string) ([]byte, error) {
	tm := taskSnapshotMeta{
		Operator:        opMeta,
		InputWatermarks: map[string]int64{},
		LastOutWM:       t.lastOutWM.Load(),
		SideKind:        sideKind,
	}
	for _, in := range t.inputs {
		tm.InputWatermarks[in.channelID] = in.lastWM
	}
	return encodeTaskMeta(tm)
}
