package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/streamforge/streamforge/internal/core"
)

func TestBoundedQueueCapsAndBackpressure(t *testing.T) {
	q := NewBoundedQueue(QueueConfig{MaxRecords: 2, MaxBytes: 1 << 20})
	ctx := context.Background()
	ev := &core.Event{ID: "e", Payload: []byte(`{"a":1}`)}
	for i := 0; i < 2; i++ {
		if err := q.Send(ctx, core.DataEnvelope(1, "ch", uint64(i), ev)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	// Third send must block (bounded records).
	blocked := make(chan error, 1)
	go func() { blocked <- q.Send(ctx, core.DataEnvelope(1, "ch", 2, ev)) }()
	select {
	case err := <-blocked:
		t.Fatalf("send should have blocked, returned %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	st := q.Stats()
	if st.Records != 2 || st.PeakRecords != 2 || st.BlockedSends != 1 {
		t.Fatalf("unexpected stats: %+v", st)
	}
	// Receive frees space and unblocks the sender.
	if _, err := q.Receive(ctx); err != nil {
		t.Fatalf("receive: %v", err)
	}
	select {
	case err := <-blocked:
		if err != nil {
			t.Fatalf("blocked send failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatalf("sender stayed blocked after receive")
	}
}

func TestBoundedQueueByteCapAndClose(t *testing.T) {
	q := NewBoundedQueue(QueueConfig{MaxRecords: 100, MaxBytes: 400})
	ctx := context.Background()
	big := &core.Event{ID: "big", Payload: make([]byte, 150)}
	if err := q.Send(ctx, core.DataEnvelope(1, "ch", 0, big)); err != nil {
		t.Fatalf("first send: %v", err)
	}
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := q.Send(cctx, core.DataEnvelope(1, "ch", 1, big)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("byte cap should block second send, got %v", err)
	}
	_ = q.Close()
	if _, err := q.Receive(ctx); err != nil {
		t.Fatalf("queued item should drain after close: %v", err)
	}
	if _, err := q.Receive(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after drain, got %v", err)
	}
}

func TestOversizedEnvelopeNeverEntersEmptyQueue(t *testing.T) {
	q := NewBoundedQueue(QueueConfig{MaxRecords: 4, MaxBytes: 200})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := q.Send(ctx, core.DataEnvelope(1, "ch", 0, &core.Event{Payload: make([]byte, 300)}))
	if err == nil || ctx.Err() != nil || q.Stats().PeakBytes != 0 {
		t.Fatalf("oversize record must fail immediately: %v %+v", err, q.Stats())
	}
}
