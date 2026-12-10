// Package jobexecution runs accepted Jobs in the background and reports what
// each execution did to the Control Plane.
//
// The Dispatcher is the bridge between a RunJob acknowledgment, which must
// answer immediately, and a container execution, which may take minutes. It
// bounds how many executions run at once, ties every execution to the Runner
// process lifetime instead of to the RPC that dispatched it, and reports a
// running and a terminal status for each accepted Job.
package jobexecution

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	runnerv1 "github.com/MohamedMBG/ZeroYaml/runner/gen/runner/v1"
	"github.com/MohamedMBG/ZeroYaml/runner/internal/jobstatus"
	"github.com/MohamedMBG/ZeroYaml/runner/internal/sandbox"
)

// DeadlineClockSkewAllowance permits a bounded clock difference at admission and execution.
const DeadlineClockSkewAllowance = 5 * time.Second

var (
	// ErrAtCapacity means every execution slot is in use. The Job was not
	// accepted and may be dispatched to another Runner.
	ErrAtCapacity = errors.New("runner is already running its maximum number of concurrent jobs")

	// ErrQuarantined means cleanup is unconfirmed and operator recovery is required.
	ErrQuarantined = errors.New("runner requires recovery after incomplete cleanup")

	// ErrClosed means the Runner is shutting down and accepts no new Jobs.
	ErrClosed = errors.New("runner is shutting down and accepts no new jobs")

	// ErrDrainIncomplete means Close returned before every execution had
	// finished, because its context ended first.
	ErrDrainIncomplete = errors.New("job executions did not finish within the shutdown budget")
)

// Executor runs one resolved Job to completion.
type Executor interface {
	Run(ctx context.Context, spec sandbox.Spec) sandbox.Result
}

// StatusReporter delivers one execution observation to the Control Plane.
type StatusReporter interface {
	Report(ctx context.Context, report jobstatus.Report) (jobstatus.Result, error)
}

// Dispatcher accepts Jobs and runs each one on its own goroutine, bounded by a
// fixed number of execution slots.
//
// Every execution runs under the lifetime context passed to NewDispatcher, so
// cancelling it stops running containers. Close then waits for every execution
// to finish its cleanup and final report, bounded by the caller's shutdown
// budget.
type Dispatcher struct {
	lifetime context.Context
	executor Executor
	reporter StatusReporter
	settings sandbox.Settings
	logger   *slog.Logger
	now      func() time.Time

	slots chan struct{}

	// active counts executions that have started and not yet returned. It is
	// read by Close to report how much work an incomplete drain left behind.
	active atomic.Int64

	// mu guards closed and orders every running.Add before Close calls
	// running.Wait, as sync.WaitGroup requires.
	mu            sync.Mutex
	closed        bool
	quarantined   bool
	running       sync.WaitGroup
	cancellations map[string]context.CancelFunc
}

// NewDispatcher creates a Dispatcher that runs at most maxConcurrentJobs
// executions at once. Executions stop when lifetime is cancelled.
func NewDispatcher(
	lifetime context.Context,
	executor Executor,
	reporter StatusReporter,
	settings sandbox.Settings,
	maxConcurrentJobs int,
	logger *slog.Logger,
) *Dispatcher {
	return &Dispatcher{
		lifetime:      lifetime,
		executor:      executor,
		reporter:      reporter,
		settings:      settings,
		logger:        logger,
		now:           time.Now,
		slots:         make(chan struct{}, maxConcurrentJobs),
		cancellations: make(map[string]context.CancelFunc),
	}
}

// Submit maps job onto a container execution and starts it in the background.
//
// It returns without blocking. An error means the Job was not started: an
// error wrapping sandbox.ErrUnsupportedJob names a Job this Runner cannot
// execute, while ErrAtCapacity, ErrClosed and ErrQuarantined describe Runner state.
// An active duplicate acknowledges the existing execution without starting another.
func (d *Dispatcher) Submit(job *runnerv1.JobSpecification) error {
	spec, err := sandbox.NewSpec(job, d.settings)
	if err != nil {
		return err
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.quarantined {
		return ErrQuarantined
	}
	if d.closed || d.lifetime.Err() != nil {
		return ErrClosed
	}

	// An in-flight duplicate is acknowledged without starting a second sandbox.
	if _, active := d.cancellations[spec.JobID]; active {
		return nil
	}
	select {
	case d.slots <- struct{}{}:
	default:
		return ErrAtCapacity
	}

	var ctx context.Context
	var cancel context.CancelFunc
	if deadline := job.GetDeadline(); deadline != nil {
		ctx, cancel = context.WithDeadline(d.lifetime, deadline.AsTime().Add(DeadlineClockSkewAllowance))
	} else {
		ctx, cancel = context.WithCancel(d.lifetime)
	}

	d.cancellations[spec.JobID] = cancel
	d.running.Add(1)
	d.active.Add(1)
	go d.execute(ctx, cancel, spec)

	return nil
}

// AcceptingWork reports readiness independently of transient slot occupancy.
func (d *Dispatcher) AcceptingWork() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.closed && !d.quarantined && d.lifetime.Err() == nil
}

// Cancel signals the sandbox and reports whether it is still registered.
func (d *Dispatcher) Cancel(jobID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	cancel, active := d.cancellations[jobID]
	if active {
		cancel()
	}
	return active
}

// Close stops accepting Jobs and waits for every running execution to return,
// bounded by ctx. Callers cancel the lifetime context first so that running
// containers stop instead of running to completion.
//
// It returns an error wrapping ErrDrainIncomplete when ctx ends before every
// execution has returned, so the caller can terminate within its shutdown
// budget instead of waiting on container cleanup or a status report for an
// unbounded time. Executions the drain did not wait for keep running until the
// process exits; their Docker resources carry the io.zeroyaml.managed label and
// the reported execution identifier, so leftovers stay attributable.
func (d *Dispatcher) Close(ctx context.Context) error {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()

	drained := make(chan struct{})
	go func() {
		d.running.Wait()
		close(drained)
	}()

	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: %d job execution(s) were still finishing", ErrDrainIncomplete, d.active.Load())
	}
}

func (d *Dispatcher) execute(ctx context.Context, cancel context.CancelFunc, spec sandbox.Spec) {
	defer cancel()
	defer d.running.Done()
	defer d.active.Add(-1)

	startedAt := d.now()
	d.report(jobstatus.Running(spec.JobID, startedAt))

	result := d.executor.Run(ctx, spec)
	completedAt := d.now()

	// Confirmed cleanup releases the slot before
	// the terminal report: a Control Plane that dispatches the next pipeline
	// step when that report arrives must find the capacity free.
	d.mu.Lock()
	if result.CleanupIncomplete {
		// Keep the slot and cancellation entry quarantined. A terminal error
		// describes incomplete cleanup without admitting replacement work.
		d.quarantined = true
	} else {
		delete(d.cancellations, spec.JobID)
		<-d.slots
	}
	d.mu.Unlock()

	d.logResult(spec, result, completedAt.Sub(startedAt))
	d.report(terminalReport(spec.JobID, startedAt, completedAt, result))
}

// report sends one observation. It is detached from the lifetime context so
// that the terminal report of an execution cancelled by shutdown still reaches
// the Control Plane; the Reporter bounds every call with its own timeout. A
// failed report is already logged by the Reporter and never retried here.
func (d *Dispatcher) report(report jobstatus.Report) {
	_, _ = d.reporter.Report(context.WithoutCancel(d.lifetime), report)
}

func (d *Dispatcher) logResult(spec sandbox.Spec, result sandbox.Result, duration time.Duration) {
	attributes := []slog.Attr{
		slog.String("job_id", spec.JobID),
		slog.String("execution_id", result.ExecutionID),
		slog.String("outcome", string(result.Outcome)),
		slog.Duration("duration", duration),
	}
	if result.ExitCode != nil {
		attributes = append(attributes, slog.Int("exit_code", int(*result.ExitCode)))
	}

	level := slog.LevelInfo
	if result.Outcome != sandbox.OutcomeSucceeded {
		level = slog.LevelWarn
		attributes = append(attributes, slog.String("message", result.Message))
	}

	d.logger.LogAttrs(context.Background(), level, "job execution finished", attributes...)
}

// terminalReport maps a sandbox result onto the execution status contract.
func terminalReport(jobID string, startedAt time.Time, completedAt time.Time, result sandbox.Result) jobstatus.Report {
	switch result.Outcome {
	case sandbox.OutcomeSucceeded:
		return jobstatus.Succeeded(jobID, startedAt, completedAt, 0)
	case sandbox.OutcomeFailed:
		return jobstatus.Failed(jobID, startedAt, completedAt, result.ExitCode, jobstatus.FailureNonZeroExit, result.Message)
	case sandbox.OutcomeTimedOut:
		if result.RunDeadlineExceeded {
			return jobstatus.Failed(jobID, startedAt, completedAt, nil, jobstatus.FailureRunTimeout, result.Message)
		}
		return jobstatus.Failed(jobID, startedAt, completedAt, nil, jobstatus.FailureTimeout, result.Message)
	case sandbox.OutcomeCancelled:
		return jobstatus.Failed(jobID, startedAt, completedAt, nil, jobstatus.FailureCancelled, result.Message)
	default:
		message := result.Message
		if message == "" {
			message = fmt.Sprintf("execution ended with unrecognized outcome %q", result.Outcome)
		}

		return jobstatus.Failed(jobID, startedAt, completedAt, nil, jobstatus.FailureExecutionError, message)
	}
}
