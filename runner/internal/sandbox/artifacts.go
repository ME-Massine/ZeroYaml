package sandbox

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"strings"
	"time"

	"github.com/MohamedMBG/ZeroYaml/runner/internal/joblogs"
	"google.golang.org/grpc/status"
)

// WithArtifacts enables best-effort opaque archive delivery. Call before sharing
// the sandbox. The command has exited before collection; cleanup always follows.
// reportTimeout is the terminal status reporter's configured RPC budget.
func (s *Sandbox) WithArtifacts(binary string, sink joblogs.ArtifactSink, reportTimeout time.Duration) *Sandbox {
	s.artifactReportTimeout = reportTimeout
	s.artifactCopy = func(ctx context.Context, container, job string) error {
		// Do not use -L, a trailing slash, or /.: Docker must archive the
		// leaf itself without resolving a symbolic link at this boundary.
		// nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command
		command := exec.CommandContext(ctx, binary, "cp", container+":/workspace/artifacts", "-")
		command.Stderr = io.Discard
		command.WaitDelay = commandWaitDelay
		writer := &artifactWriter{ctx: ctx, sink: sink, job: job}
		root := &artifactRootWriter{destination: writer}
		command.Stdout = root
		if err := command.Run(); err != nil {
			if root.err != nil {
				return root.err
			}
			if writer.err != nil {
				return writer.err
			}
			return errors.New("artifact copy failed")
		}
		if !root.validated {
			return errArtifactRoot
		}
		if err := writer.flush(); err != nil {
			return err
		}
		return sink.UploadArtifact(ctx, job, writer.offset, nil, true)
	}
	return s
}

var errArtifactRoot = errors.New("artifact root is not a real directory")

// Gate the raw stream before sending any bytes. Docker owns archive generation;
// only its first logical entry is inspected, and no entry is extracted.
type artifactRootWriter struct {
	destination io.Writer
	prefix      []byte
	validated   bool
	err         error
}

func (w *artifactRootWriter) Write(data []byte) (int, error) {
	if w.validated {
		return w.destination.Write(data)
	}
	const maxRootHeader = 64 << 10
	n := min(len(data), maxRootHeader-len(w.prefix))
	w.prefix = append(w.prefix, data[:n]...)
	header, err := tar.NewReader(bytes.NewReader(w.prefix)).Next()
	if (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) && len(w.prefix) < maxRootHeader {
		return n, nil
	}
	if err != nil || header.Typeflag != tar.TypeDir || strings.TrimSuffix(header.Name, "/") != "artifacts" || header.Linkname != "" {
		w.err = errArtifactRoot
		return 0, w.err
	}
	w.validated = true
	if _, err := w.destination.Write(w.prefix); err != nil {
		w.err = err
		return n, err
	}
	w.prefix = nil
	tail, err := w.destination.Write(data[n:])
	return n + tail, err
}

type artifactWriter struct {
	ctx     context.Context
	sink    joblogs.ArtifactSink
	job     string
	offset  int64
	pending []byte
	err     error
}

func (w *artifactWriter) flush() error {
	if len(w.pending) == 0 {
		return nil
	}
	if err := w.sink.UploadArtifact(w.ctx, w.job, w.offset, w.pending, false); err != nil {
		w.err = err
		return err
	}
	w.offset += int64(len(w.pending))
	w.pending = w.pending[:0]
	return nil
}
func (w *artifactWriter) Write(data []byte) (int, error) {
	written := 0
	for len(data) > 0 {
		n := min(len(data), 65536-len(w.pending))
		if w.offset+int64(len(w.pending))+int64(n) > 100<<20 {
			w.err = errors.New("artifact size limit exceeded")
			return written, w.err
		}
		w.pending = append(w.pending, data[:n]...)
		written += n
		data = data[n:]
		if len(w.pending) == 65536 {
			if err := w.flush(); err != nil {
				return written, err
			}
		}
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
	budget := 2 * time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		// Reserve both Docker removals (container and workspace), CLI shutdown
		// allowances for the copy and both removals, and the terminal report.
		// A log sink can also need its final post-cleanup flush.
		cutoff := deadline.Add(-s.cleanupTimeout).Add(-s.cleanupTimeout).
			Add(-3 * commandWaitDelay).Add(-s.artifactReportTimeout)
		if s.logs != nil {
			cutoff = cutoff.Add(-s.logFinalTimeout)
		}
		budget = min(budget, time.Until(cutoff))
		if budget <= 0 {
			s.logger.WarnContext(ctx, "job artifact capture skipped",
				slog.String("job_id", job), slog.String("reason", "insufficient time before execution deadline"))
			return
		}
	}
	captureCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if err := s.artifactCopy(captureCtx, container, job); err != nil {
		fields := []any{slog.String("job_id", job)}
		if st, ok := status.FromError(err); ok {
			// Log the stable code, not the remote message or Docker output.
			fields = append(fields, slog.String("grpc_code", st.Code().String()))
			s.logger.WarnContext(ctx, "job artifact upload failed", fields...)
		} else {
			s.logger.WarnContext(ctx, "job artifact copy failed", fields...)
		}
	}
}
