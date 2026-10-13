// Package conveyor implements a Postgres-backed background job queue.
// Handlers must tolerate repeated execution and honor context cancellation.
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
}

// TypedJob provides decoded arguments and metadata to a worker.
type TypedJob[T Args] struct {
	Job
	Args T
}
type Handler[T Args] func(context.Context, *TypedJob[T]) error
type workerFunc func(context.Context, *Job) error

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
