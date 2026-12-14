package sandbox

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type artifactSinkFunc func(context.Context, string, int64, []byte, bool) error

func (f artifactSinkFunc) UploadArtifact(ctx context.Context, job string, offset int64, data []byte, complete bool) error {
	return f(ctx, job, offset, data, complete)
}

func TestArtifactCopyDrainsSlowSinkAfterProcessExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	var command *exec.Cmd
	var data bytes.Buffer
	complete := false
	sink := artifactSinkFunc(func(ctx context.Context, _ string, offset int64, chunk []byte, published bool) error {
		if data.Len() == 0 && !published {
			if err := waitForArtifactProcessExit(ctx, command.Process.Pid); err != nil {
				return err
			}
			timer := time.NewTimer(commandWaitDelay + 300*time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if offset != int64(data.Len()) || complete {
			t.Fatalf("offset=%d complete=%v", offset, complete)
		}
		complete = published
		_, err := data.Write(chunk)
		return err
	})
	err := copyArtifact(ctx, func(ctx context.Context) *exec.Cmd {
		command = artifactTestCommand(ctx, "archive")
		return command
	}, sink, "job")
	if err != nil || !complete || !bytes.Equal(data.Bytes(), testArtifactArchive(t)) {
		t.Fatalf("copy err=%v complete=%v bytes=%d", err, complete, data.Len())
	}
}

// Observe actual child exit without reaping it; exec.Cmd.Wait still owns
// reaping. ECHILD means a concurrent Wait has already reaped the started child.
func waitForArtifactProcessExit(ctx context.Context, pid int) error {
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		var info unix.Siginfo
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT|unix.WNOHANG, nil)
		switch {
		case errors.Is(err, unix.ECHILD), err == nil && info.Signo != 0:
			return nil
		case err != nil && !errors.Is(err, unix.EINTR):
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}
