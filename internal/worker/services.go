package worker

import (
	"context"
	"io"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/transport"
)

type workerService struct {
	pb.UnimplementedWorkerServiceServer
	w *Worker
}

func (s *workerService) PrepareTasks(ctx context.Context, req *pb.PrepareTasksRequest) (*pb.PrepareTasksResponse, error) {
	return s.w.exec.PrepareTasks(req), nil
}

func (s *workerService) StartTasks(ctx context.Context, req *pb.StartTasksRequest) (*pb.Ack, error) {
	if err := s.w.exec.StartTasks(req.JobId, req.Attempt); err != nil {
		return &pb.Ack{Ok: false, Message: err.Error()}, nil
	}
	return &pb.Ack{Ok: true}, nil
}

func (s *workerService) StopAttempt(ctx context.Context, req *pb.StopAttemptRequest) (*pb.Ack, error) {
	if err := s.w.exec.StopAttempt(req.JobId, req.Attempt); err != nil {
		return &pb.Ack{Ok: false, Message: err.Error()}, nil
	}
	return &pb.Ack{Ok: true}, nil
}

func (s *workerService) TriggerCheckpoint(ctx context.Context, req *pb.WorkerTriggerCheckpointRequest) (*pb.Ack, error) {
	if err := s.w.exec.TriggerCheckpoint(req); err != nil {
		return &pb.Ack{Ok: false, Message: err.Error()}, nil
	}
	return &pb.Ack{Ok: true}, nil
}

func (s *workerService) Health(ctx context.Context, req *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{
		Ok: true, WorkerId: s.w.cfg.ID,
		ActiveTasks: int32(s.w.exec.ActiveTaskCount()), Slots: int32(s.w.cfg.Slots),
	}, nil
}

type channelService struct {
	pb.UnimplementedDataChannelServiceServer
	w *Worker
}

// Stream receives ordered envelopes for one logical channel on this worker.
// Each envelope is acknowledged only after it has been enqueued into the bounded
// input queue, giving credit-based backpressure to the remote sender.
func (s *channelService) Stream(stream pb.DataChannelService_StreamServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	open := first.GetOpen()
	if open == nil {
		return status.Error(codes.InvalidArgument, "first channel frame must be ChannelOpen")
	}
	q, err := s.w.exec.GetInputQueue(open.JobId, open.Attempt, open.ChannelId)
	if err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	for {
		frame, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch body := frame.Body.(type) {
		case *pb.ChannelFrame_Envelope:
			env := transport.PBToEnvelope(body.Envelope)
			if env.Attempt != open.Attempt || env.ChannelID != open.ChannelId {
				return status.Errorf(codes.FailedPrecondition, "envelope attempt/channel mismatch on %s", open.ChannelId)
			}
			if err := q.Send(stream.Context(), env); err != nil {
				return status.Errorf(codes.Aborted, "enqueue failed on %s: %v", open.ChannelId, err)
			}
			if err := stream.Send(&pb.ChannelAck{Sequence: env.Sequence, Ok: true}); err != nil {
				return err
			}
		case *pb.ChannelFrame_Close:
			return nil
		default:
			return status.Error(codes.InvalidArgument, "unexpected channel frame type")
		}
	}
}
