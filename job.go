// Package conveyor implements a Postgres-backed background job queue.
//
// Use Migrate to install the embedded schema, Register to associate an Args kind
// with a typed handler, and NewClient to configure queue concurrency. EnqueueTx
// atomically commits a job with application writes in a caller-owned pgx.Tx.
// Client.Run claims jobs with SKIP LOCKED and renews leases while handlers run.
// Cancellation drains workers until the configured shutdown timeout.
//
// Delivery is at-least-once: handlers must tolerate repeated execution and honor
// context cancellation. Lease fencing protects queue state, not external effects.
// Stable idempotency keys or transactional effects are required for business safety.
// PeriodicJob supports durable cron scheduling; WorkflowStep supports DAGs and
// optional saga compensation. DashboardHandler and MetricsHandler expose admin
// views and Prometheus metrics in the caller's HTTP server.
package conveyor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Args identifies a stable job kind. Changing Kind breaks persisted jobs.
type Args interface{ Kind() string }

type State string

const (
	StateScheduled State = "scheduled"
	StateAvailable State = "available"
	StateRunning   State = "running"
	StateRetryable State = "retryable"
	StateCompleted State = "completed"
	StateCancelled State = "cancelled"
	StateDiscarded State = "discarded"
)

// Job is the persisted job metadata. Lower Priority values run first.
type Job struct {
	ID             int64
	Kind           string
	Queue          string
	Args           json.RawMessage
	State          State
	Priority       int
	Attempt        int
	MaxAttempts    int
	RunAt          time.Time
	CreatedAt      time.Time
	StartedAt      *time.Time
	FinishedAt     *time.Time
	LeaseExpiresAt *time.Time
	UniqueKey      *string
	Output         json.RawMessage
	WorkflowID     *int64
	StepName       *string
	Compensation   bool
	// Inputs contains committed outputs of direct dependencies, keyed by step
	// name. Compensation jobs also receive their own forward step's output.
	Inputs map[string]json.RawMessage
}

// TypedJob provides decoded arguments and metadata to a worker.
type TypedJob[T Args] struct {
	Job
	Args T
}
type Handler[T Args] func(context.Context, *TypedJob[T]) error
type workerFunc func(context.Context, *Job) error

// RegisterStep registers a typed handler with a JSON-serializable result.
// Its output is persisted atomically with successful job completion.
func RegisterStep[T Args, O any](workers *Workers, handler func(context.Context, *TypedJob[T]) (O, error)) error {
	if workers == nil || handler == nil {
		return errors.New("conveyor: workers and handler are required")
	}
	var zero T
	kind, err := argsKind(zero)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.handlers == nil {
		workers.handlers = make(map[string]workerFunc)
	}
	if _, exists := workers.handlers[kind]; exists {
		return fmt.Errorf("conveyor: duplicate worker %q", kind)
	}
	workers.handlers[kind] = func(ctx context.Context, j *Job) error {
		var args T
		if err := json.Unmarshal(j.Args, &args); err != nil {
			return fmt.Errorf("decode %s: %w", kind, err)
		}
		output, err := handler(ctx, &TypedJob[T]{Job: *j, Args: args})
		if err != nil {
			return err
		}
		payload, err := json.Marshal(output)
		if err != nil {
			return fmt.Errorf("conveyor: encode output: %w", err)
		}
		j.Output = payload
		return nil
	}
	return nil
}

// DependencyOutput decodes an output made available to a workflow handler.
func DependencyOutput[O any](job Job, name string) (O, error) {
	var output O
	raw, ok := job.Inputs[name]
	if !ok {
		return output, fmt.Errorf("conveyor: dependency output %q unavailable", name)
	}
	if err := json.Unmarshal(raw, &output); err != nil {
		return output, fmt.Errorf("conveyor: decode output %q: %w", name, err)
	}
	return output, nil
}

func marshalArgs(args Args) ([]byte, error) {
	payload, err := json.Marshal(args)
	if err != nil {
		return nil, fmt.Errorf("conveyor: encode args: %w", err)
	}
	return payload, nil
}

// Workers is safe for concurrent registration and lookups. A Client snapshots
// it at construction; register all handlers before calling NewClient.
type Workers struct {
	mu       sync.RWMutex
	handlers map[string]workerFunc
}

// Register adds a typed handler. Go does not support generic methods, so this
// is a package function. Use value argument types with a constant Kind method.
func Register[T Args](workers *Workers, handler Handler[T]) error {
	if workers == nil || handler == nil {
		return errors.New("conveyor: workers and handler are required")
	}
	var zero T
	kind, err := argsKind(zero)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.handlers == nil {
		workers.handlers = make(map[string]workerFunc)
	}
	if _, ok := workers.handlers[kind]; ok {
		return fmt.Errorf("conveyor: duplicate worker %q", kind)
	}
	workers.handlers[kind] = func(ctx context.Context, job *Job) error {
		var args T
		if err := json.Unmarshal(job.Args, &args); err != nil {
			return fmt.Errorf("decode %s: %w", kind, err)
		}
		return handler(ctx, &TypedJob[T]{Job: *job, Args: args})
	}
	return nil
}

func argsKind(args Args) (kind string, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("conveyor: Kind panicked: %v", v)
		}
	}()
	if args == nil {
		return "", errors.New("conveyor: nil args")
	}
	kind = args.Kind()
	if kind == "" {
		return "", errors.New("conveyor: empty kind")
	}
	return kind, nil
}
