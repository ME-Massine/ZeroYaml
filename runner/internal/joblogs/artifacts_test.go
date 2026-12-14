package joblogs

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"testing/synctest"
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

func TestArtifactRetriesOnlyPrewriteRejection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		code     codes.Code
		attempts int
		result   codes.Code
	}{
		{"temporary contention", 2, codes.Aborted, 3, codes.OK},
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
			if actual := status.Code(sendArtifactChunk(ctx, time.Second, client, req)); actual != tc.result || calls != tc.attempts {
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
	if actual := status.Code(sendArtifactChunk(ctx, time.Second, client, &runnerv1.PutArtifactRequest{})); actual != codes.Canceled || calls != 1 {
		t.Fatalf("status = %v, attempts = %d; want cancelled after one attempt", actual, calls)
	}
}

func TestArtifactRetriesUntilCaptureDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		calls := 0
		client := artifactClientFunc(func(attempt context.Context, _ *runnerv1.PutArtifactRequest) (*runnerv1.PutArtifactResponse, error) {
			calls++
			deadline, ok := attempt.Deadline()
			if !ok || time.Until(deadline) > 100*time.Millisecond {
				t.Fatal("RPC attempt is not independently bounded")
			}
			return nil, status.Error(codes.Aborted, "admission busy")
		})
		if code := status.Code(sendArtifactChunk(ctx, 100*time.Millisecond, client, &runnerv1.PutArtifactRequest{})); code != codes.DeadlineExceeded || calls <= 5 {
			t.Fatalf("status = %v, attempts = %d; want capture deadline after more than five attempts", code, calls)
		}
	})
}

func TestTwoConcurrentArtifactUploadsBothPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Model one available server worker and one storage write held beyond the
		// old 375 ms retry window. Reject contention before changing any bytes.
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		worker := make(chan struct{}, 1)
		firstEntered := make(chan struct{})
		results := make(chan error, 2)
		archives := make(map[string][]byte)
		published := make(map[string]bool)
		client := artifactClientFunc(func(_ context.Context, req *runnerv1.PutArtifactRequest) (*runnerv1.PutArtifactResponse, error) {
			select {
			case worker <- struct{}{}:
				defer func() { <-worker }()
			default:
				return nil, status.Error(codes.Aborted, "admission busy")
			}
			if req.JobId == "first" && req.Offset == 0 {
				close(firstEntered)
				time.Sleep(time.Second)
			}
			if req.Offset != int64(len(archives[req.JobId])) || published[req.JobId] {
				return nil, status.Error(codes.FailedPrecondition, "wrong offset or duplicate publication")
			}
			archives[req.JobId] = append(archives[req.JobId], req.Content...)
			published[req.JobId] = req.Complete
			return &runnerv1.PutArtifactResponse{}, nil
		})
		first := bytes.Repeat([]byte{1}, 2*64*1024+17)
		second := bytes.Repeat([]byte{2}, 2*64*1024+31)
		upload := func(job string, data []byte) {
			send := func(offset int, chunk []byte, complete bool) error {
				return sendArtifactChunk(ctx, 2*time.Second, client, &runnerv1.PutArtifactRequest{
					JobId: job, Offset: int64(offset), Content: chunk, Complete: complete,
				})
			}
			for offset := 0; offset < len(data); {
				end := min(offset+64*1024, len(data))
				if err := send(offset, data[offset:end], false); err != nil {
					results <- fmt.Errorf("upload %s: %w", job, err)
					return
				}
				offset = end
			}
			results <- send(len(data), nil, true)
		}
		go upload("first", first)
		<-firstEntered
		go upload("second", second)
		for range 2 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if !published["first"] || !published["second"] || !bytes.Equal(archives["first"], first) || !bytes.Equal(archives["second"], second) {
			t.Fatal("both full archives must be published with exact bytes")
		}
	})
}
