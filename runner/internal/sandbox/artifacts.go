package sandbox

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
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
		return copyArtifact(ctx, func(copyCtx context.Context) *exec.Cmd {
			// Do not use -L, a trailing slash, or /.: Docker must archive the
			// leaf itself without resolving a symbolic link at this boundary.
			// nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command
			command := exec.CommandContext(copyCtx, binary, "cp", container+":/workspace/artifacts", "-")
			command.WaitDelay = commandWaitDelay
			return command
		}, sink, job)
	}
	return s
}

var (
	errArtifactRoot     = errors.New("artifact root is not a real directory")
	errArtifactMissing  = errors.New("no artifact directory")
	errArtifactTooLarge = errors.New("artifact size limit exceeded")
	errArtifactDocker   = errors.New("Docker artifact copy failed")
)

func copyArtifact(ctx context.Context, newCommand func(context.Context) *exec.Cmd, sink joblogs.ArtifactSink, job string) error {
	copyCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	command := newCommand(copyCtx)
	var stderr artifactCopyStderr
	command.Stderr = &stderr
	stdout, err := command.StdoutPipe()
	if err != nil {
		return errArtifactDocker
	}
	if err := command.Start(); err != nil {
		return errArtifactDocker
	}
	// Drain stdout before calling Wait. Otherwise WaitDelay can cut off a
	// valid upload just because Docker finished producing bytes before the
	// sink accepted them. Closing on cancellation also unblocks a pipe read.
	stopClose := context.AfterFunc(copyCtx, func() { _ = stdout.Close() })
	defer stopClose()
	writer := &artifactWriter{ctx: copyCtx, sink: sink, job: job}
	root := &artifactRootWriter{destination: writer}
	_, copyErr := io.Copy(root, stdout)
	if copyErr != nil {
		cancel()
	}
	waitErr := command.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	if copyErr != nil {
		if errors.Is(copyErr, io.ErrClosedPipe) || errors.Is(copyErr, os.ErrClosed) {
			return errArtifactDocker
		}
		return copyErr
	}
	if waitErr != nil {
		if !root.validated && stderr.missingDirectory() {
			return errArtifactMissing
		}
		return errArtifactDocker
	}
	if !root.validated {
		return errArtifactRoot
	}
	if err := writer.flush(); err != nil {
		return err
	}
	return sink.UploadArtifact(copyCtx, job, writer.offset, nil, true)
}

// Docker diagnostics are bounded and never logged; only the specific missing
// source message is recognized as the normal "no artifacts" case.
type artifactCopyStderr struct{ prefix []byte }

func (w *artifactCopyStderr) Write(data []byte) (int, error) {
	const maxDiagnostic = 4096
	n := min(len(data), maxDiagnostic-len(w.prefix))
	w.prefix = append(w.prefix, data[:n]...)
	return len(data), nil
}

func (w *artifactCopyStderr) missingDirectory() bool {
	return strings.Contains(strings.ToLower(string(w.prefix)), "could not find the file /workspace/artifacts in container")
}

// Gate the raw stream before sending any bytes. Docker owns archive generation;
// only its first logical entry is inspected, and no entry is extracted.
type artifactRootWriter struct {
	destination io.Writer
	prefix      []byte
	validated   bool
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
		return 0, errArtifactRoot
	}
	w.validated = true
	if _, err := w.destination.Write(w.prefix); err != nil {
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
}

func (w *artifactWriter) flush() error {
	if len(w.pending) == 0 {
		return nil
	}
	if err := w.sink.UploadArtifact(w.ctx, w.job, w.offset, w.pending, false); err != nil {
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
			return written, errArtifactTooLarge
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
	if err := s.artifactCopy(captureCtx, container, job); err != nil && !errors.Is(err, errArtifactMissing) {
		fields := []any{slog.String("job_id", job)}
		if st, ok := status.FromError(err); ok {
			// Log the stable code, not the remote message or Docker output.
			fields = append(fields, slog.String("grpc_code", st.Code().String()))
			s.logger.WarnContext(ctx, "job artifact upload failed", fields...)
		} else {
			reason := "docker_copy_failed"
			switch {
			case errors.Is(err, errArtifactRoot):
				reason = "invalid_artifact_root"
			case errors.Is(err, errArtifactTooLarge):
				reason = "archive_size_limit"
			case errors.Is(err, context.DeadlineExceeded):
				reason = "capture_deadline"
			case errors.Is(err, context.Canceled):
				reason = "capture_cancelled"
			}
			s.logger.WarnContext(ctx, "job artifact copy failed", append(fields, slog.String("reason", reason))...)
		}
	}
}
