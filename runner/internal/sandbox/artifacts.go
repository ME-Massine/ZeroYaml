package sandbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"time"

	"github.com/MohamedMBG/ZeroYaml/runner/internal/joblogs"
)

// WithArtifacts enables best-effort opaque archive delivery. Call before sharing
// the sandbox. The command has exited before collection; cleanup always follows.
func (s *Sandbox) WithArtifacts(binary string, sink joblogs.ArtifactSink) *Sandbox {
	s.artifactCopy = func(ctx context.Context, container, job string) error {
		// nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command
		command := exec.CommandContext(ctx, binary, "cp", container+":/workspace/artifacts/.", "-")
		command.Stderr = io.Discard
		command.WaitDelay = commandWaitDelay
		writer := &artifactWriter{ctx: ctx, sink: sink, job: job}
		command.Stdout = writer
		if err := command.Run(); err != nil {
			return errors.New("artifact copy or delivery failed")
		}
		return sink.UploadArtifact(ctx, job, writer.offset, nil, true)
	}
	return s
}

type artifactWriter struct {
	ctx    context.Context
	sink   joblogs.ArtifactSink
	job    string
	offset int64
}

func (w *artifactWriter) Write(data []byte) (int, error) {
	written := 0
	for len(data) > 0 {
		n := min(len(data), 65536)
		// A local hard bound also protects older or misconfigured receivers.
		if w.offset > (100<<20)-int64(n) {
			return written, errors.New("artifact size limit exceeded")
		}
		if err := w.sink.UploadArtifact(w.ctx, w.job, w.offset, data[:n], false); err != nil {
			return written, err
		}
		w.offset += int64(n)
		written += n
		data = data[n:]
	}
	return written, nil
}

func (s *Sandbox) collectArtifacts(ctx context.Context, container, job string) {
	if s.artifactCopy == nil {
		return
	}
	// Never extend shutdown or collect a changing workspace after interruption.
	if ctx.Err() != nil {
		return
	}
	captureCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := s.artifactCopy(captureCtx, container, job); err != nil {
		s.logger.WarnContext(ctx, "job artifact unavailable", slog.String("job_id", job))
	}
}
