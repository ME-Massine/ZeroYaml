package grpcserver

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"strings"

	runnerv1 "github.com/MohamedMBG/ZeroYaml/runner/gen/runner/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type jobCanceller interface {
	Cancel(jobID string) bool
}

// CancelJob authenticates and signals the execution on this process. Repeated
// requests may signal the same context, including while cleanup is in progress.
func (s *Server) CancelJob(ctx context.Context, req *runnerv1.CancelJobRequest) (*runnerv1.CancelJobResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	jobID := req.GetJobId()
	if jobID == "" || len(jobID) > maxLoggedValueLength || strings.ContainsRune(jobID, 0) {
		return nil, status.Error(codes.InvalidArgument, "job_id is invalid")
	}
	if len(s.cancellationKey) == 0 {
		return nil, status.Error(codes.Unimplemented, "job cancellation is disabled")
	}
	mac := hmac.New(sha256.New, s.cancellationKey)
	mac.Write([]byte(strings.Join([]string{"zeroyaml.cancel-job.v1", jobID, req.GetRunnerId(), req.GetInstanceId()}, "\x00")))
	if !hmac.Equal(mac.Sum(nil), req.GetAuthentication()) {
		return nil, status.Error(codes.Unauthenticated, "job cancellation authentication failed")
	}
	if req.GetRunnerId() != s.identity.RunnerID || req.GetInstanceId() != s.identity.InstanceID {
		return nil, status.Error(codes.FailedPrecondition, "cancellation targets another Runner process")
	}
	canceller, enabled := s.jobs.(jobCanceller)
	if !enabled {
		return &runnerv1.CancelJobResponse{}, nil
	}
	return &runnerv1.CancelJobResponse{Active: canceller.Cancel(jobID)}, nil
}
