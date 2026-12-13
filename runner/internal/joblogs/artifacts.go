package joblogs

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runnerv1 "github.com/MohamedMBG/ZeroYaml/runner/gen/runner/v1"
)

// UploadArtifact sends an opaque tar stream using the same authenticated connection
// as output. Publication happens only after the Docker copy process succeeds.
func (r *Reporter) UploadArtifact(ctx context.Context, job string, offset int64, data []byte, complete bool) error {
	callCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	client := runnerv1.NewJobArtifactServiceClient(r.connection)
	request := &runnerv1.PutArtifactRequest{
		JobId: job, RunnerId: r.identity.RunnerID, InstanceId: r.identity.InstanceID,
		Offset: offset, Content: data, Complete: complete,
	}
	return sendArtifactChunk(callCtx, client, request)
}

// ABORTED is reserved for admission rejection before a write. Retrying any other
// status risks duplicating a committed chunk if its acknowledgement was lost.
func sendArtifactChunk(ctx context.Context, client runnerv1.JobArtifactServiceClient, request *runnerv1.PutArtifactRequest) error {
	const maxAttempts = 5
	backoff := 25 * time.Millisecond
	for attempt := 1; ; attempt++ {
		_, err := client.PutArtifact(ctx, request)
		if status.Code(err) != codes.Aborted || attempt == maxAttempts {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
			backoff *= 2
		}
	}
}

// ArtifactSink receives sequential chunks and an empty publication marker.
type ArtifactSink interface {
	UploadArtifact(context.Context, string, int64, []byte, bool) error
}
