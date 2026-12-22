package coordinator

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
)

type controlServer struct {
	pb.UnimplementedCoordinatorServiceServer
	s *Service
}

func (c *controlServer) RegisterWorker(ctx context.Context, req *pb.RegisterWorkerRequest) (*pb.RegisterWorkerResponse, error) {
	if req.WorkerId == "" || req.Address == "" {
		return nil, status.Error(codes.InvalidArgument, "worker_id and address are required")
	}
	return c.s.handleRegister(req), nil
}

func (c *controlServer) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	return c.s.handleHeartbeat(req), nil
}

func (c *controlServer) ReportTaskStatus(ctx context.Context, req *pb.TaskStatusReport) (*pb.Ack, error) {
	return c.s.handleReportStatus(req), nil
}

func (c *controlServer) AckCheckpoint(ctx context.Context, req *pb.CheckpointAck) (*pb.Ack, error) {
	return c.s.handleAck(req), nil
}

func (c *controlServer) SubmitJob(ctx context.Context, req *pb.SubmitJobRequest) (*pb.JobReply, error) {
	j, err := c.s.SubmitJobSpec([]byte(req.SpecYaml))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return jobReply(j), nil
}

func (c *controlServer) GetJob(ctx context.Context, req *pb.GetJobRequest) (*pb.JobReply, error) {
	c.s.mu.Lock()
	j, ok := c.s.jobs[req.JobId]
	if !ok {
		c.s.mu.Unlock()
		return nil, status.Errorf(codes.NotFound, "job %s not found", req.JobId)
	}
	reply := jobReply(j)
	c.s.mu.Unlock()
	return reply, nil
}

func (c *controlServer) CancelJob(ctx context.Context, req *pb.CancelJobRequest) (*pb.Ack, error) {
	if err := c.s.CancelJob(req.JobId); err != nil {
		return &pb.Ack{Ok: false, Message: err.Error()}, nil
	}
	return &pb.Ack{Ok: true}, nil
}

func (c *controlServer) TriggerCheckpoint(ctx context.Context, req *pb.TriggerCheckpointRequest) (*pb.TriggerCheckpointResponse, error) {
	id, err := c.s.TriggerCheckpointAPI(req.JobId)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &pb.TriggerCheckpointResponse{CheckpointId: id, Message: "checkpoint triggered"}, nil
}

func jobReply(j *jobRuntime) *pb.JobReply {
	return &pb.JobReply{
		JobId: j.id, State: j.state, Attempt: j.attempt, GraphHash: j.graphHash, Error: j.errMsg,
	}
}

var _ = fmt.Sprintf
