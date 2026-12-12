package joblogs

import (
	"context"

	runnerv1 "github.com/MohamedMBG/ZeroYaml/runner/gen/runner/v1"
)

// UploadArtifact sends an opaque tar stream using the same authenticated connection
// as output. Publication happens only after the Docker copy process succeeds.
func (r *Reporter) UploadArtifact(ctx context.Context, job string, offset int64, data []byte, complete bool) error {
	callCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	_, err := runnerv1.NewJobArtifactServiceClient(r.connection).PutArtifact(callCtx, &runnerv1.PutArtifactRequest{
		JobId: job, RunnerId: r.identity.RunnerID, InstanceId: r.identity.InstanceID,
		Offset: offset, Content: data, Complete: complete,
	})
	return err
}

// ArtifactSink receives sequential chunks and an empty publication marker.
type ArtifactSink interface {
	UploadArtifact(context.Context, string, int64, []byte, bool) error
}
