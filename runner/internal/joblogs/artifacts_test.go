package joblogs

import (
	"context"
	"testing"
	"time"

	runnerv1 "github.com/MohamedMBG/ZeroYaml/runner/gen/runner/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type artifactClientFunc func(context.Context, *runnerv1.PutArtifactRequest) (*runnerv1.PutArtifactResponse, error)

func (f artifactClientFunc) PutArtifact(ctx context.Context, req *runnerv1.PutArtifactRequest, _ ...grpc.CallOption) (*runnerv1.PutArtifactResponse, error) {
	return f(ctx, req)
}

func TestArtifactRetriesOnlyPrewriteRejectionAndBoundsAttempts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		code     codes.Code
		attempts int
		result   codes.Code
	}{
		{"temporary contention", 2, codes.Aborted, 3, codes.OK},
		{"persistent contention", 10, codes.Aborted, 5, codes.Aborted},
		{"quota exhaustion", 1, codes.ResourceExhausted, 1, codes.ResourceExhausted},
		{"ambiguous transport failure", 1, codes.Unavailable, 1, codes.Unavailable},
		{"ambiguous internal failure", 1, codes.Internal, 1, codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			req := &runnerv1.PutArtifactRequest{JobId: "job", Offset: 42, Content: []byte{1}}
			calls := 0
			client := artifactClientFunc(func(_ context.Context, current *runnerv1.PutArtifactRequest) (*runnerv1.PutArtifactResponse, error) {
				calls++
				if current != req {
					t.Fatalf("attempt %d changed the chunk", calls)
				}
				if calls <= tc.failures {
					return nil, status.Error(tc.code, "synthetic failure")
				}
				return &runnerv1.PutArtifactResponse{}, nil
			})
			if actual := status.Code(sendArtifactChunk(ctx, client, req)); actual != tc.result || calls != tc.attempts {
				t.Fatalf("status = %v, attempts = %d; want %v, %d", actual, calls, tc.result, tc.attempts)
			}
		})
	}
}

func TestArtifactContentionBackoffStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	client := artifactClientFunc(func(context.Context, *runnerv1.PutArtifactRequest) (*runnerv1.PutArtifactResponse, error) {
		calls++
		cancel()
		return nil, status.Error(codes.Aborted, "admission busy")
	})
	if actual := status.Code(sendArtifactChunk(ctx, client, &runnerv1.PutArtifactRequest{})); actual != codes.Canceled || calls != 1 {
		t.Fatalf("status = %v, attempts = %d; want cancelled after one attempt", actual, calls)
	}
}
