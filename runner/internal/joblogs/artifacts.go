package joblogs

import (
	"context"
	"crypto/rand"
	"math/big"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runnerv1 "github.com/MohamedMBG/ZeroYaml/runner/gen/runner/v1"
)

// UploadArtifact sends an opaque tar stream using the same authenticated connection
// as output. Publication happens only after the Docker copy process succeeds.
func (r *Reporter) UploadArtifact(ctx context.Context, job string, offset int64, data []byte, complete bool) error {
	// The capture context normally owns the retry budget. Keep other callers
	// bounded too, while applying the configured timeout to each RPC attempt.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.timeout)
		defer cancel()
	}
	client := runnerv1.NewJobArtifactServiceClient(r.connection)
	request := &runnerv1.PutArtifactRequest{
		JobId: job, RunnerId: r.identity.RunnerID, InstanceId: r.identity.InstanceID,
		Offset: offset, Content: data, Complete: complete,
	}
	return sendArtifactChunk(ctx, r.timeout, client, request)
}

// ABORTED is reserved for an explicit refusal before any chunk bytes are
// accepted or before an empty completion marker publishes metadata. Retrying
// any other status risks repeating a committed request with a lost acknowledgement.
func sendArtifactChunk(ctx context.Context, callTimeout time.Duration, client runnerv1.JobArtifactServiceClient, request *runnerv1.PutArtifactRequest) error {
	const maxBackoff = 250 * time.Millisecond
	backoff := 25 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		attempt, cancel := context.WithTimeout(ctx, callTimeout)
		_, err := client.PutArtifact(attempt, request)
		cancel()
		if status.Code(err) != codes.Aborted {
			return err
		}

		// Jitter concurrent uploaders instead of repeatedly waking them together.
		jitter, randomErr := rand.Int(rand.Reader, big.NewInt(int64(backoff/2)))
		if randomErr != nil {
			return status.Error(codes.Internal, "artifact jitter unavailable")
		}
		delay := backoff/2 + time.Duration(jitter.Int64())
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
			backoff = min(2*backoff, maxBackoff)
		}
	}
}

// ArtifactSink receives sequential chunks and an empty publication marker.
type ArtifactSink interface {
	UploadArtifact(context.Context, string, int64, []byte, bool) error
}
