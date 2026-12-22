package runtime

import (
	"fmt"
	"time"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/eventtime"
	"github.com/streamforge/streamforge/internal/source"
)

func (t *taskInstance) runSource() error {
	t.setStatus(StatusRunning)
	defer func() {
		if t.src != nil {
			t.src.Close()
		}
	}()
	readers := t.src.Readers

	taskWM := func() int64 {
		if len(t.srcTrackers) == 0 {
			return core.TerminalWatermark
		}
		vals := make([]int64, len(t.srcTrackers))
		for i, tr := range t.srcTrackers {
			vals[i] = tr.Current()
		}
		return eventtime.CombineWatermarks(vals)
	}
	publishWM := func() error {
		wm := taskWM()
		if wm == core.NoWatermark {
			return nil
		}
		if wm > t.lastOutWM.Load() {
			if err := t.emitter.EmitWatermark(wm); err != nil {
				return err
			}
			t.lastOutWM.Store(wm)
			t.taskWM.Store(wm)
			t.metrics.Set("watermark", wm)
		}
		return nil
	}

	reportExhausted := func() error {
		if err := publishWM(); err != nil {
			return err
		}
		if t.lastOutWM.Load() != core.TerminalWatermark {
			if err := t.emitter.EmitWatermark(core.TerminalWatermark); err != nil {
				return err
			}
			t.lastOutWM.Store(core.TerminalWatermark)
		}
		t.taskWM.Store(core.TerminalWatermark)
		t.metrics.Set("watermark", core.TerminalWatermark)
		t.exec.hooks.ReportStatus(t.jobID, t.attempt, t.taskID, "INPUT_EXHAUSTED", "")
		return nil
	}

	allExhausted := false
	if len(readers) == 0 {
		allExhausted = true
		if err := reportExhausted(); err != nil {
			return err
		}
	} else {
		allDone := true
		for _, tr := range t.srcTrackers {
			if !tr.Finished {
				allDone = false
				break
			}
		}
		if allDone {
			allExhausted = true
			if err := reportExhausted(); err != nil {
				return err
			}
		}
	}

	cursor := 0
	for {
		if err := t.ctx.Err(); err != nil {
			return err
		}
		select {
		case msg := <-t.srcCtrl:
			stop, err := t.handleSourceTrigger(msg)
			if err != nil {
				return err
			}
			if stop {
				return nil
			}
			continue
		default:
		}
		if allExhausted {
			select {
			case <-t.ctx.Done():
				return t.ctx.Err()
			case msg := <-t.srcCtrl:
				stop, err := t.handleSourceTrigger(msg)
				if err != nil {
					return err
				}
				if stop {
					return nil
				}
			}
			continue
		}

		readAny := false
		for tries := 0; tries < len(readers); tries++ {
			idx := cursor
			cursor = (cursor + 1) % len(readers)
			r := readers[idx]
			if t.srcTrackers[idx].Finished {
				continue
			}
			line, lineStart, ok, err := r.ReadLine()
			if err != nil {
				return fmt.Errorf("source partition %d: %w", r.Partition, err)
			}
			if !ok {
				if !t.src.Spec.Follow {
					if r.HasIncompleteTrailingLine() && !t.incomplete[idx] {
						t.incomplete[idx] = true
						pe := &source.ParseError{Reason: "incomplete_trailing_line", Detail: "EOF reached without trailing newline; line not consumed"}
						off := r.State().NextOffset
						if err := t.emitReject(source.RejectEvent(t.jobID, t.src.Spec.ID, r.Partition, off, nil, pe)); err != nil {
							return err
						}
					}
					t.srcTrackers[idx].MarkFinished()
					r.MarkFinished()
					r.UpdateProgress(t.srcTrackers[idx].MaxSeenMs, core.TerminalWatermark)
					t.metrics.Add("partitions_finished", 1)
					if err := publishWM(); err != nil {
						return err
					}
				}
				continue
			}
			readAny = true
			ev, pe := source.ParseLine(t.src.Spec.ID, r.Partition, lineStart, line, t.src.Spec.RequiredFields, t.src.Spec.MaxRecordBytes)
			if pe != nil {
				if err := t.emitReject(source.RejectEvent(t.jobID, t.src.Spec.ID, r.Partition, lineStart, line, pe)); err != nil {
					return err
				}
				break
			}
			t.metrics.Add("events_read", 1)
			if err := t.emitter.EmitEvent(ev); err != nil {
				return err
			}
			newWM := t.srcTrackers[idx].Observe(ev.EventTimeMs)
			r.UpdateProgress(t.srcTrackers[idx].MaxSeenMs, newWM)
			if err := publishWM(); err != nil {
				return err
			}
			break
		}

		allDone := true
		for _, tr := range t.srcTrackers {
			if !tr.Finished {
				allDone = false
				break
			}
		}
		if allDone && !allExhausted {
			allExhausted = true
			if err := reportExhausted(); err != nil {
				return err
			}
			continue
		}
		if !readAny && !allExhausted {
			if t.src.Spec.Follow {
				if err := publishWM(); err != nil {
					return err
				}
				select {
				case <-t.ctx.Done():
					return t.ctx.Err()
				case msg := <-t.srcCtrl:
					stop, err := t.handleSourceTrigger(msg)
					if err != nil {
						return err
					}
					if stop {
						return nil
					}
				case <-time.After(25 * time.Millisecond):
				}
			} else {
				select {
				case <-t.ctx.Done():
					return t.ctx.Err()
				case <-time.After(2 * time.Millisecond):
				}
			}
		}
	}
}
