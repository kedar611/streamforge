package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	streamforgev1 "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/core"
)

// RemoteWindow is the maximum number of unacknowledged envelopes in flight on a
// remote channel. The receiver acknowledges each envelope only after it was enqueued
// into its bounded input queue, providing credit-based backpressure.
const RemoteWindow = 64

// RemoteSender implements Channel.Send over the gRPC DataChannelService bidi stream.
// Envelopes are queued in a bounded local queue and streamed by a pump goroutine.
type RemoteSender struct {
	channelID string
	jobID     string
	attempt   uint64
	fromTask  string
	toTask    string

	client   streamforgev1.DataChannelServiceClient
	queue    *BoundedQueue
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	onError  func(error)

	mu      sync.Mutex
	err     error
	closing bool

	sent  atomic.Int64
	acked atomic.Int64
}

// NewRemoteSender starts a gRPC channel sender. onError is called once if the stream fails.
func NewRemoteSender(
	client streamforgev1.DataChannelServiceClient,
	jobID string,
	attempt uint64,
	channelID, fromTask, toTask string,
	cfg QueueConfig,
	onError func(error),
) *RemoteSender {
	ctx, cancel := context.WithCancel(context.Background())
	r := &RemoteSender{
		channelID: channelID,
		jobID:     jobID,
		attempt:   attempt,
		fromTask:  fromTask,
		toTask:    toTask,
		client:    client,
		queue:     NewBoundedQueue(cfg),
		ctx:       ctx,
		cancel:    cancel,
		onError:   onError,
	}
	r.wg.Add(1)
	go r.run()
	return r
}

func (r *RemoteSender) run() {
	defer r.wg.Done()
	var stream streamforgev1.DataChannelService_StreamClient
	var slots chan struct{}
	var readerDone chan struct{}

	openStream := func() error {
		st, err := r.client.Stream(r.ctx)
		if err != nil {
			return fmt.Errorf("open remote channel %s: %w", r.channelID, err)
		}
		open := &streamforgev1.ChannelFrame{Body: &streamforgev1.ChannelFrame_Open{Open: &streamforgev1.ChannelOpen{
			JobId:     r.jobID,
			Attempt:   r.attempt,
			ChannelId: r.channelID,
			FromTask:  r.fromTask,
			ToTask:    r.toTask,
		}}}
		if err := st.Send(open); err != nil {
			return fmt.Errorf("send open on %s: %w", r.channelID, err)
		}
		stream = st
		slots = make(chan struct{}, RemoteWindow)
		readerDone = make(chan struct{})
		go r.readAcks(st, slots, readerDone)
		return nil
	}

	for {
		env, err := r.queue.Receive(r.ctx)
		if err != nil {
			if errors.Is(err, ErrClosed) {
				// Graceful drain complete: wait for all in-flight envelopes to be acknowledged
				// before closing the stream, otherwise queued barriers/END could be aborted.
				if stream != nil {
					for r.acked.Load() < r.sent.Load() {
						select {
						case <-r.ctx.Done():
							<-readerDone
							return
						case <-time.After(time.Millisecond):
						}
					}
					_ = stream.Send(&streamforgev1.ChannelFrame{Body: &streamforgev1.ChannelFrame_Close{Close: &streamforgev1.ChannelClose{Reason: "done"}}})
					_ = stream.CloseSend()
					r.cancel()
					<-readerDone
				}
				return
			}
			r.fail(err)
			if readerDone != nil {
				<-readerDone
			}
			return
		}
		if stream == nil {
			// Lazy open: all workers complete PrepareTasks before any task starts, so the
			// receiver-side input queue is guaranteed to exist when the first envelope flows.
			if err := openStream(); err != nil {
				r.fail(err)
				return
			}
		}
		select {
		case slots <- struct{}{}:
		case <-r.ctx.Done():
			<-readerDone
			return
		}
		frame := &streamforgev1.ChannelFrame{Body: &streamforgev1.ChannelFrame_Envelope{Envelope: EnvelopeToPB(env)}}
		if err := stream.Send(frame); err != nil {
			r.fail(fmt.Errorf("send on %s: %w", r.channelID, err))
			<-readerDone
			return
		}
		r.sent.Add(1)
	}
}

// readAcks receives per-envelope credits from the receiver and releases send slots.
func (r *RemoteSender) readAcks(stream streamforgev1.DataChannelService_StreamClient, slots chan struct{}, done chan struct{}) {
	defer close(done)
	for {
		ack, err := stream.Recv()
		if err != nil {
			if r.isClosing() && (errors.Is(err, io.EOF) || status.Code(err) == codes.Canceled) {
				return
			}
			r.fail(fmt.Errorf("receive ack on %s: %w", r.channelID, err))
			return
		}
		if !ack.Ok {
			r.fail(fmt.Errorf("channel %s rejected envelope %d: %s", r.channelID, ack.Sequence, ack.Error))
			return
		}
		r.acked.Add(1)
		select {
		case <-slots:
		case <-r.ctx.Done():
			return
		}
	}
}

func (r *RemoteSender) fail(err error) {
	r.mu.Lock()
	first := r.err == nil
	if first {
		r.err = err
	}
	r.mu.Unlock()
	r.cancel()
	if first && r.onError != nil {
		r.onError(err)
	}
}

func (r *RemoteSender) isClosing() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closing
}

// Err returns the sticky stream error, if any.
func (r *RemoteSender) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// Send queues an envelope for the remote channel. It blocks when the outgoing queue is full.
func (r *RemoteSender) Send(ctx context.Context, msg core.Envelope) error {
	if err := r.Err(); err != nil {
		return err
	}
	if err := r.queue.Send(ctx, msg); err != nil {
		if errors.Is(err, ErrClosed) {
			if rerr := r.Err(); rerr != nil {
				return rerr
			}
		}
		return err
	}
	return nil
}

// Receive is not supported on a sender.
func (r *RemoteSender) Receive(ctx context.Context) (core.Envelope, error) {
	return core.Envelope{}, errors.New("remote sender cannot receive")
}

// CloseGraceful drains all queued envelopes and waits for receiver acknowledgments before
// closing the stream. Used when an execution completed normally so no envelope is lost.
func (r *RemoteSender) CloseGraceful(timeout time.Duration) error {
	r.mu.Lock()
	r.closing = true
	r.mu.Unlock()
	_ = r.queue.Close()
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
	r.cancel()
	return nil
}

// Close drains queued envelopes, closes the stream and waits for the pump to finish.
func (r *RemoteSender) Close() error {
	r.mu.Lock()
	r.closing = true
	r.mu.Unlock()
	_ = r.queue.Close()
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
	r.cancel()
	return nil
}
