// Package sandbox executes one Job inside isolated Docker containers.
//
// Every execution owns three Docker resources, all named after a random
// execution identifier and labelled io.zeroyaml.managed=true:
//
//  1. a workspace volume, mounted at /workspace;
//  2. a checkout container that fetches the repository revision into the
//     volume with git;
//  3. the Job container, which runs the dispatched command with the dispatched
//     working directory.
//
// The Runner never runs the Job command on its host. It only drives the Docker
// CLI with explicit argument vectors, so no shell on the host interprets
// request content.
//
// Every resource is removed before Run returns, whether the command succeeded,
// failed, timed out, or was cancelled. Removal uses its own bounded context, so
// a cancelled execution still cleans up.
//
// An execution only ever mounts its own workspace volume. Because docker
// volume create silently reuses an existing volume of the same name, each
// execution labels its volume with a private claim token and verifies the
// token before any container mounts the volume. A volume claimed by another
// execution is never mounted and never removed.
package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/MohamedMBG/ZeroYaml/runner/internal/joblogs"
	"google.golang.org/grpc/status"
)

// defaultCleanupTimeout bounds each removal command. Removal runs after the
// execution context may already be done, so it needs a budget of its own.
const defaultCleanupTimeout = 30 * time.Second

// defaultLogDrainTimeout bounds log delivery that is still running after the
// Job command has exited, so slow delivery cannot hold the container until the
// execution deadline. Delivery sends one chunk at a time; the bound fits a full
// 1 MiB backlog at about 136 ms per acknowledgment. Following stops once the
// capture budget is spent, so the bound only matters while delivery is slow.
const defaultLogDrainTimeout = 35 * time.Second

// defaultLogFinalTimeout bounds the final log flush when the execution was not
// cancelled, including after a timeout. Close sends at most the two pending
// chunks and the final marker. Without its own bound each send would only be
// limited by the Sink's per-call timeout, so a slow ingress could delay the
// terminal status report by three call timeouts while the Job keeps its
// concurrency slot. Together with the drain bound, output delivery after
// command exit takes at most 40 seconds, excluding container cleanup.
const defaultLogFinalTimeout = 5 * time.Second

// maxLogCloseTimeout caps the final log flush after a cancellation. The bound is
// also limited to a fifth of the Runner shutdown budget, so the log close never
// consumes the time reserved for container cleanup and the terminal status
// report, even with a short ZEROYAML_RUNNER_SHUTDOWN_TIMEOUT.
const maxLogCloseTimeout = time.Second

// Outcome categorizes how an execution ended.
type Outcome string

const (
	// OutcomeSucceeded is a command that exited with code 0.
	OutcomeSucceeded Outcome = "succeeded"

	// OutcomeFailed is a command that ran to completion with a non-zero code.
	OutcomeFailed Outcome = "failed"

	// OutcomeTimedOut is an execution stopped because it exceeded Spec.Timeout.
	OutcomeTimedOut Outcome = "timed_out"

	// OutcomeCancelled is an execution stopped because its caller cancelled it,
	// for example during Runner shutdown.
	OutcomeCancelled Outcome = "cancelled"

	// OutcomeExecutionError is an execution the Runner could not carry out, for
	// example because Docker was unreachable or the checkout failed.
	OutcomeExecutionError Outcome = "execution_error"
)

var errCleanupIncomplete = errors.New("Docker resource cleanup incomplete")

// Result describes how one execution ended, including unconfirmed resource release.
type Result struct {
	// CleanupIncomplete requires operator recovery before this Runner admits more work.
	CleanupIncomplete bool
	// RunDeadlineExceeded records the first deadline cause before cleanup.
	RunDeadlineExceeded bool
	Outcome             Outcome

	// ExitCode is the Job command's exit code. It is nil when the command did
	// not run to completion, so an absent code is never mistaken for success.
	ExitCode *int32

	// Message is an operator-facing diagnostic. It never contains command
	// output or the repository location.
	Message string

	// ExecutionID names the Docker resources of this execution, so operators
	// can correlate Runner logs with leftover resources.
	ExecutionID string
}

// dockerFunc runs one Docker CLI command and returns its standard output.
type dockerFunc func(ctx context.Context, args ...string) (string, error)

// Sandbox runs Jobs in Docker containers. It holds no per-execution state, so
// one instance may run concurrent executions.
type Sandbox struct {
	artifactCopy          func(context.Context, string, string) error
	artifactReportTimeout time.Duration
	docker                dockerFunc
	stream                dockerStreamFunc
	logs                  joblogs.Sink
	newID                 func() (string, error)
	newClaim              func() (string, error)
	cleanupTimeout        time.Duration
	logFinalTimeout       time.Duration
	// logCloseTimeout replaces logFinalTimeout after a cancellation.
	logCloseTimeout time.Duration
	logDrainTimeout time.Duration
	logger          *slog.Logger
}

// jobOutput is the Job container's log capture. started records that the
// container start was attempted; before that no command output can exist, so
// Run sends no final marker.
type jobOutput struct {
	jobID   string
	capture *joblogs.Capture
	started bool
}

// New creates a Sandbox that drives the Docker CLI found at dockerBinary and
// delivers bounded Job output to logs. A nil sink disables log following.
// shutdownTimeout is the Runner's shutdown budget; it bounds the final log
// flush after a cancellation.
func New(dockerBinary string, logger *slog.Logger, logs joblogs.Sink, shutdownTimeout time.Duration) *Sandbox {
	s := newSandbox(cliDocker(dockerBinary), newExecutionID, defaultCleanupTimeout, logger)
	s.stream = cliDockerStream(dockerBinary)
	s.logs = logs
	s.logCloseTimeout = logCloseTimeout(shutdownTimeout)
	return s
}

func logCloseTimeout(shutdownTimeout time.Duration) time.Duration {
	return min(maxLogCloseTimeout, shutdownTimeout/5)
}

func newSandbox(
	docker dockerFunc,
	newID func() (string, error),
	cleanupTimeout time.Duration,
	logger *slog.Logger,
) *Sandbox {
	return &Sandbox{
		docker:          docker,
		newID:           newID,
		newClaim:        newWorkspaceClaim,
		cleanupTimeout:  cleanupTimeout,
		logFinalTimeout: defaultLogFinalTimeout,
		logCloseTimeout: maxLogCloseTimeout,
		logDrainTimeout: defaultLogDrainTimeout,
		logger:          logger,
	}
}

// Run executes spec and reports how it ended. It never returns before every
// Docker resource it created has been removed or its removal has failed and
// been propagated as incomplete cleanup.
//
// Cancelling ctx stops the execution and yields OutcomeCancelled; exceeding
// spec.Timeout yields OutcomeTimedOut.
func (s *Sandbox) Run(ctx context.Context, spec Spec) Result {
	localTimeout := errors.New("local execution budget exceeded")
	runCtx, cancel := context.WithTimeoutCause(ctx, spec.Timeout, localTimeout)
	defer cancel()
	executionID, err := s.newID()
	if err != nil {
		return Result{Outcome: OutcomeExecutionError, Message: fmt.Sprintf("generate execution identifier: %v", err)}
	}
	s.logger.InfoContext(ctx, "job execution starting", slog.String("execution_id", executionID))

	output := &jobOutput{jobID: spec.JobID, capture: joblogs.NewCapture(runCtx, spec.JobID, s.logs)}
	result := s.run(ctx, runCtx, executionID, spec, output)
	result.ExecutionID = executionID
	result.RunDeadlineExceeded = result.Outcome == OutcomeTimedOut && spec.DeadlineIsRunTimeout &&
		errors.Is(context.Cause(runCtx), context.DeadlineExceeded)
	if output.started {
		interrupted := result.Outcome == OutcomeCancelled || result.Outcome == OutcomeTimedOut || result.Outcome == OutcomeExecutionError
		s.closeLog(ctx, output.capture, interrupted)
	}

	return result
}

// closeLog sends the final log marker after cleanup. The close is detached
// from a cancelled execution but always bounded; after a cancellation the
// shorter shutdown-derived bound protects the terminal status report.
func (s *Sandbox) closeLog(ctx context.Context, capture *joblogs.Capture, interrupted bool) {
	closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), s.logFinalTimeout)
	defer closeCancel()
	if err := capture.CloseOnShutdown(closeCtx, ctx, s.logCloseTimeout, interrupted); err != nil {
		// Remote error messages may carry payloads, so only the classification is logged.
		s.logger.WarnContext(ctx, "job output final marker was not acknowledged",
			slog.String("code", status.Code(err).String()),
			slog.Bool("deadline_exceeded", errors.Is(err, context.DeadlineExceeded)))
	}
}

func (s *Sandbox) run(ctx context.Context, runCtx context.Context, executionID string, spec Spec, output *jobOutput) (result Result) {
	names := newResourceNames(executionID)
	claim, err := s.newClaim()
	if err != nil {
		return Result{Outcome: OutcomeExecutionError, Message: fmt.Sprintf("generate workspace claim: %v", err)}
	}

	if _, err := s.docker(runCtx, volumeCreateArgs(names, claim)...); err != nil {
		// A failed create never proves that nothing was created: the daemon may
		// have created the volume and then lost the response, for example when
		// the CLI was stopped or the connection broke. The volume is therefore
		// removed after every create failure, but only when it carries this
		// execution's claim, so a same-named workspace of another execution is
		// never deleted.
		if claimant, inspectErr := s.workspaceClaimant(ctx, names); inspectErr != nil {
			checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cleanupTimeout)
			found, listErr := s.docker(checkCtx, "volume", "ls", "--quiet", "--filter", "name=^"+names.volume+"$")
			cancel()
			if listErr != nil || strings.TrimSpace(found) != "" {
				return Result{Outcome: OutcomeExecutionError, CleanupIncomplete: true,
					Message: "workspace absence could not be confirmed after failed creation"}
			}
		} else if claimant == claim {
			if cleanupErr := s.remove(ctx, executionID, "workspace volume", "volume", "rm", "--force", names.volume); cleanupErr != nil {
				return Result{Outcome: OutcomeExecutionError, CleanupIncomplete: true, Message: errCleanupIncomplete.Error()}
			}
		}

		return s.interrupted(ctx, runCtx, "workspace creation", err)
	}

	claimant, err := s.workspaceClaimant(ctx, names)
	if err != nil {
		// Ownership is unknown, so removing the volume could delete another
		// execution's workspace. It stays labelled for manual cleanup.
		s.logger.WarnContext(ctx, "workspace volume ownership could not be verified; volume left for manual cleanup",
			slog.String("execution_id", executionID), slog.String("error", err.Error()))

		return Result{Outcome: OutcomeExecutionError, CleanupIncomplete: true, Message: "workspace ownership check failed; cleanup incomplete"}
	}
	if claimant != claim {
		s.logger.WarnContext(ctx, "workspace volume already belongs to another execution",
			slog.String("execution_id", executionID), slog.String("volume", names.volume))

		return Result{
			Outcome: OutcomeExecutionError,
			Message: fmt.Sprintf("workspace volume %s already belongs to another execution; it was left untouched", names.volume),
		}
	}
	defer func() {
		if err := s.remove(ctx, executionID, "workspace volume", "volume", "rm", "--force", names.volume); err != nil {
			result = Result{Outcome: OutcomeExecutionError, CleanupIncomplete: true, Message: errCleanupIncomplete.Error()}
		}
	}()

	checkoutExitCode, err := s.runContainer(ctx, runCtx, executionID, names.checkout, checkoutCreateArgs(spec, names), nil)
	if err != nil {
		return s.interrupted(ctx, runCtx, "source checkout", err)
	}
	if checkoutExitCode != 0 {
		return Result{
			Outcome: OutcomeExecutionError,
			Message: fmt.Sprintf(
				"source checkout exited with code %d; verify that the repository location and revision are reachable from the runner",
				checkoutExitCode,
			),
		}
	}

	exitCode, err := s.runContainer(ctx, runCtx, executionID, names.job, jobCreateArgs(spec, names, s.logs != nil), output)
	if err != nil {
		return s.interrupted(ctx, runCtx, "job command", err)
	}

	if exitCode != 0 {
		return Result{
			Outcome:  OutcomeFailed,
			ExitCode: &exitCode,
			Message:  fmt.Sprintf("job command exited with code %d", exitCode),
		}
	}

	return Result{Outcome: OutcomeSucceeded, ExitCode: &exitCode, Message: "job command exited with code 0"}
}

// runContainer creates, starts, and waits for one container, then removes it.
// Containers are removed explicitly instead of with --rm so that docker wait
// can always read the exit code before the container disappears. output is nil
// for a container whose output is not captured.
func (s *Sandbox) runContainer(
	ctx context.Context,
	runCtx context.Context,
	executionID string,
	name string,
	createArgs []string,
	output *jobOutput,
) (exit int32, resultErr error) {
	created, err := s.docker(runCtx, createArgs...)
	if err != nil {
		// The container may exist even though the create call failed: a create
		// stopped by the deadline or a cancellation during a slow image pull, or
		// one whose response was lost, still leaves the named container behind.
		// It is therefore removed by name after every create failure.
		cleanupErr := s.removeAfterFailedCreate(ctx, executionID, "container", "rm", "--force", "--volumes", name)

		return 0, errors.Join(err, cleanupErr)
	}

	containerID := strings.TrimSpace(created)
	if containerID == "" {
		return 0, errors.New("docker create returned no container ID")
	}
	defer func() {
		resultErr = errors.Join(resultErr, s.remove(ctx, executionID, "container", "rm", "--force", "--volumes", containerID))
	}()

	if output != nil {
		// A failed start may still have run the command, so its output is
		// closed with a final marker from here on.
		output.started = true
	}
	if _, err := s.docker(runCtx, "start", containerID); err != nil {
		return 0, err
	}
	// Observe the command exit independently of log delivery, which can still
	// be stalled when a successful command reaches its execution deadline.
	type waitResult struct {
		output string
		err    error
	}
	wait := make(chan waitResult, 1)
	go func() {
		output, err := s.docker(runCtx, "wait", containerID)
		wait <- waitResult{output, err}
	}()
	var followed chan error
	followCtx, stopFollowing := context.WithCancel(runCtx)
	defer stopFollowing()
	if s.logs != nil && output != nil && s.stream != nil {
		// Following after start also reads output from a command that already
		// exited. Checkout output is excluded because it can contain credentials.
		capture := output.capture
		followed = make(chan error, 1)
		go func() {
			followed <- s.stream(followCtx, capture.Writer(joblogs.Stdout), capture.Writer(joblogs.Stderr), containerID)
		}()
	}

	result := <-wait
	if followed != nil {
		if result.err != nil {
			// Without an observed exit, the container may still be running and
			// its follower would not end on its own. The wait error is the
			// reported failure, so the stop is not logged separately.
			stopLogs(followed, stopFollowing, output.capture)
		} else {
			s.drainLogs(ctx, runCtx, executionID, followed, stopFollowing, output.capture)
		}
	}
	if result.err != nil {
		return 0, result.err
	}

	if output != nil && result.err == nil {
		s.collectArtifacts(runCtx, containerID, output.jobID)
	}

	exitCode, err := strconv.ParseInt(strings.TrimSpace(result.output), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("docker wait returned an unreadable exit code: %w", err)
	}

	return int32(exitCode), nil
}

// drainLogs waits for the follower after the command has exited. Slow but
// successful delivery must not hold the container, the concurrency slot, and
// the terminal status report until spec.Timeout, so the drain is bounded by
// logDrainTimeout and output still unread when the bound expires is reported
// as incomplete.
//
// A follower stopped by the execution deadline or a cancellation of runCtx
// worked as designed: its output is incomplete, but no capture failure is
// logged, so the warning stays reserved for Docker stream errors.
func (s *Sandbox) drainLogs(
	ctx context.Context,
	runCtx context.Context,
	executionID string,
	followed <-chan error,
	stopFollowing context.CancelFunc,
	capture *joblogs.Capture,
) {
	timer := time.NewTimer(s.logDrainTimeout)
	defer timer.Stop()
	var err error
	select {
	case err = <-followed:
	case <-timer.C:
		stopLogs(followed, stopFollowing, capture)
		s.logger.WarnContext(ctx, "job log drain exceeded its bound", slog.String("execution_id", executionID),
			slog.Duration("log_drain_timeout", s.logDrainTimeout))
		return
	}
	if err == nil {
		return
	}
	capture.MarkIncomplete()
	stopped := runCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
	if !stopped {
		s.logger.WarnContext(ctx, "job log capture interrupted", slog.String("execution_id", executionID))
	}
}

// stopLogs cancels in-flight and later data delivery before stopping the
// follower, so a follower blocked on a send returns without waiting for the
// Sink's call timeout. The output is marked incomplete; Close still sends the
// pending chunks and the final marker.
func stopLogs(followed <-chan error, stopFollowing context.CancelFunc, capture *joblogs.Capture) {
	capture.StopDelivery()
	stopFollowing()
	<-followed
}

// interrupted classifies an execution that stopped before a command exited.
// Cancellation is checked before the deadline because a Runner shutdown must
// be reported as a cancellation even if the time budget also ran out.
func (s *Sandbox) interrupted(ctx context.Context, runCtx context.Context, stage string, err error) Result {
	if errors.Is(err, errCleanupIncomplete) {
		return Result{Outcome: OutcomeExecutionError, CleanupIncomplete: true, Message: errCleanupIncomplete.Error()}
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return Result{Outcome: OutcomeCancelled, Message: fmt.Sprintf("execution cancelled during %s", stage)}
	}

	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return Result{
			Outcome: OutcomeTimedOut,
			Message: fmt.Sprintf("execution deadline exceeded during %s", stage),
		}
	}

	return Result{Outcome: OutcomeExecutionError, Message: fmt.Sprintf("%s failed: %v", stage, err)}
}

// remove deletes one Docker resource with a context detached from the
// execution, so cleanup still runs after a cancellation or timeout. A failed
// removal is logged with the execution identifier and propagated as incomplete cleanup.
func (s *Sandbox) remove(ctx context.Context, executionID string, resource string, args ...string) error {
	return s.removeResource(ctx, slog.LevelWarn, executionID, resource, args...)
}

// removeAfterFailedCreate removes a resource that a failed docker create may
// have left behind. The named resource often does not exist, because the create
// failed before the daemon acted, so a failed removal here is expected and is
// recorded at debug level rather than as a warning.
func (s *Sandbox) removeAfterFailedCreate(ctx context.Context, executionID string, resource string, args ...string) error {
	err := s.removeResource(ctx, slog.LevelDebug, executionID, resource, args...)
	if err == nil {
		return nil
	}
	// A successful daemon listing proves absence without parsing localized CLI errors.
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cleanupTimeout)
	defer cancel()
	name := args[len(args)-1]
	found, checkErr := s.docker(checkCtx, "container", "ls", "--all", "--quiet", "--filter", "name=^/"+name+"$")
	if checkErr == nil && strings.TrimSpace(found) == "" {
		return nil
	}
	return err
}

func (s *Sandbox) removeResource(
	ctx context.Context,
	level slog.Level,
	executionID string,
	resource string,
	args ...string,
) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cleanupTimeout)
	defer cancel()

	// Removal is idempotent. Retry short daemon/resource-release races within
	// one cleanup deadline, independent of execution cancellation.
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if _, lastErr = s.docker(cleanupCtx, args...); lastErr == nil {
			return nil
		}
		if attempt < 2 {
			timer := time.NewTimer(time.Duration(1<<attempt) * 100 * time.Millisecond)
			select {
			case <-timer.C:
			case <-cleanupCtx.Done():
				timer.Stop()
			}
		}
		if cleanupCtx.Err() != nil {
			break
		}
	}
	s.logger.LogAttrs(ctx, level, "docker resource cleanup failed",
		slog.String("execution_id", executionID), slog.String("resource", resource),
		slog.String("error", lastErr.Error()))
	return errCleanupIncomplete
}

// workspaceClaimant reads the claim token of the execution's workspace volume.
// The read uses a context detached from the execution, like removal, so a
// cancellation that arrives right after the create cannot leave this
// execution's own volume behind as unverified.
func (s *Sandbox) workspaceClaimant(ctx context.Context, names resourceNames) (string, error) {
	inspectCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cleanupTimeout)
	defer cancel()

	claimant, err := s.docker(inspectCtx, volumeClaimArgs(names)...)

	return strings.TrimSpace(claimant), err
}

// newExecutionID returns 12 random hexadecimal characters. The identifier is
// generated rather than derived from the Job ID, which is caller-supplied and
// may contain characters Docker does not accept in resource names.
func newExecutionID() (string, error) {
	return randomHex(6)
}

// newWorkspaceClaim returns 32 random hexadecimal characters. It is independent
// of the execution ID, so an execution ID collision cannot also collide the
// claim.
func newWorkspaceClaim() (string, error) {
	return randomHex(16)
}

func randomHex(size int) (string, error) {
	value := make([]byte, size)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}

	return hex.EncodeToString(value), nil
}
