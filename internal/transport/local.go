package transport

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/streamforge/streamforge/internal/core"
)

// LocalChannel is an in-process bounded FIFO channel. The same instance is used by
// the producer (Send) and the consumer (Receive).
type LocalChannel struct {
	channelID string
	q         *BoundedQueue
}

func NewLocalChannel(channelID string, cfg QueueConfig) *LocalChannel {
	return &LocalChannel{channelID: channelID, q: NewBoundedQueue(cfg)}
}

func (c *LocalChannel) ChannelID() string { return c.channelID }

func (c *LocalChannel) Send(ctx context.Context, msg core.Envelope) error {
	return c.q.Send(ctx, msg)
}

func (c *LocalChannel) Receive(ctx context.Context) (core.Envelope, error) {
	return c.q.Receive(ctx)
}

func (c *LocalChannel) Close() error {
	return c.q.Close()
}

func (c *LocalChannel) Stats() QueueStats {
	return c.q.Stats()
}

// CallbackSender is a Channel implementation backed by a send callback. It is used
// in tests and for specialized emitters.
type CallbackSender struct {
	fn     func(ctx context.Context, msg core.Envelope) error
	closed sync.Once
}

func NewCallbackSender(fn func(ctx context.Context, msg core.Envelope) error) *CallbackSender {
	return &CallbackSender{fn: fn}
}

func (c *CallbackSender) Send(ctx context.Context, msg core.Envelope) error {
	if c.fn == nil {
		return errors.New("callback sender has no function")
	}
	return c.fn(ctx, msg)
}

func (c *CallbackSender) Receive(ctx context.Context) (core.Envelope, error) {
	return core.Envelope{}, fmt.Errorf("callback sender cannot receive")
}

func (c *CallbackSender) Close() error {
	return nil
}
