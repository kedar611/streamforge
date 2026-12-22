// Package transport implements bounded, ordered logical channels (Blueprint Page 14).
// The same Channel interface is used for in-process local channels and gRPC remote channels.
package transport

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/streamforge/streamforge/internal/core"
)

// ErrClosed is returned when a channel is closed.
var ErrClosed = errors.New("streamforge: channel closed")

// Channel is the logical transport contract (Blueprint Page 14).
type Channel interface {
	Send(ctx context.Context, msg core.Envelope) error
	Receive(ctx context.Context) (core.Envelope, error)
	Close() error
}

// QueueConfig bounds records and bytes per logical channel.
type QueueConfig struct {
	MaxRecords int   `json:"max_records"`
	MaxBytes   int64 `json:"max_bytes"`
}

func DefaultQueueConfig() QueueConfig {
	return QueueConfig{MaxRecords: 256, MaxBytes: 4 << 20}
}

func (c QueueConfig) normalize() QueueConfig {
	if c.MaxRecords <= 0 {
		c.MaxRecords = 256
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = 4 << 20
	}
	return c
}

// QueueStats are queue occupancy and backpressure measurements.
type QueueStats struct {
	Records      int   `json:"records"`
	Bytes        int64 `json:"bytes"`
	PeakRecords  int   `json:"peak_records"`
	PeakBytes    int64 `json:"peak_bytes"`
	BlockedSends int64 `json:"blocked_sends"`
	Sends        int64 `json:"sends"`
	Receives     int64 `json:"receives"`
}

// BoundedQueue is a FIFO queue with strict record and byte caps.
// Senders block when the queue is full, propagating backpressure upstream.
type BoundedQueue struct {
	mu           sync.Mutex
	cfg          QueueConfig
	items        []core.Envelope
	bytes        int64
	closed       bool
	spaceCh      chan struct{}
	itemCh       chan struct{}
	peakRecords  int
	peakBytes    int64
	blockedSends int64
	sends        int64
	receives     int64
}

func NewBoundedQueue(cfg QueueConfig) *BoundedQueue {
	return &BoundedQueue{
		cfg:     cfg.normalize(),
		spaceCh: make(chan struct{}),
		itemCh:  make(chan struct{}),
	}
}

func broadcastLocked(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

// Send enqueues an envelope, blocking until capacity (records and bytes) is available.
func (q *BoundedQueue) Send(ctx context.Context, env core.Envelope) error {
	size := core.EnvelopeSize(env)
	if size > q.cfg.MaxBytes {
		return fmt.Errorf("envelope size %d exceeds channel byte limit %d", size, q.cfg.MaxBytes)
	}
	waited := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return ErrClosed
		}
		hasRoom := len(q.items) < q.cfg.MaxRecords &&
			size <= q.cfg.MaxBytes-q.bytes
		if hasRoom {
			q.items = append(q.items, env)
			q.bytes += size
			q.sends++
			if len(q.items) > q.peakRecords {
				q.peakRecords = len(q.items)
			}
			if q.bytes > q.peakBytes {
				q.peakBytes = q.bytes
			}
			broadcastLocked(&q.itemCh)
			q.mu.Unlock()
			return nil
		}
		if !waited {
			q.blockedSends++
			waited = true
		}
		wait := q.spaceCh
		q.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Receive dequeues the oldest envelope, blocking until one is available or the queue closes.
func (q *BoundedQueue) Receive(ctx context.Context) (core.Envelope, error) {
	for {
		if err := ctx.Err(); err != nil {
			return core.Envelope{}, err
		}
		q.mu.Lock()
		if len(q.items) > 0 {
			env := q.items[0]
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = q.items[:0]
			}
			q.bytes -= core.EnvelopeSize(env)
			if q.bytes < 0 {
				q.bytes = 0
			}
			q.receives++
			broadcastLocked(&q.spaceCh)
			q.mu.Unlock()
			return env, nil
		}
		if q.closed {
			q.mu.Unlock()
			return core.Envelope{}, ErrClosed
		}
		wait := q.itemCh
		q.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return core.Envelope{}, ctx.Err()
		}
	}
}

// Close marks the queue closed; queued items can still be drained by Receive.
func (q *BoundedQueue) Close() error {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		broadcastLocked(&q.spaceCh)
		broadcastLocked(&q.itemCh)
	}
	q.mu.Unlock()
	return nil
}

// Stats returns a snapshot of queue metrics.
func (q *BoundedQueue) Stats() QueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return QueueStats{
		Records:      len(q.items),
		Bytes:        q.bytes,
		PeakRecords:  q.peakRecords,
		PeakBytes:    q.peakBytes,
		BlockedSends: q.blockedSends,
		Sends:        q.sends,
		Receives:     q.receives,
	}
}
