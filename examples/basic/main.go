package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"time"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5/pgxpool"
)

type EmailArgs struct {
	To         string `json:"to"`
	FailFirst  bool   `json:"fail_first"`
	AlwaysFail bool   `json:"always_fail"`
}

func (EmailArgs) Kind() string { return "email" }

func main() {
	if err := run(); err != nil {
		slog.Error("example failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("set DATABASE_URL (see README.md)")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err = conveyor.Migrate(ctx, pool); err != nil {
		return err
	}
	var workers conveyor.Workers
	if err = conveyor.Register(&workers, func(ctx context.Context, j *conveyor.TypedJob[EmailArgs]) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if j.Args.AlwaysFail || (j.Args.FailFirst && j.Attempt == 1) {
			return errors.New("simulated email service outage")
		}
		slog.Info("email processed (simulation)", "id", j.ID, "to", j.Args.To, "attempt", j.Attempt)
		return nil
	}); err != nil {
		return err
	}
	client, err := conveyor.NewClient(pool, &workers, conveyor.Config{
		Queues: map[string]int{"emails": 2}, RetryBase: 100 * time.Millisecond, RetryMax: time.Second,
	})
	if err != nil {
		return err
	}
	// In your application, insert an order through the same tx before EnqueueTx.
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	var ids []int64
	for _, args := range []EmailArgs{{To: "ok@example.com"}, {To: "retry@example.com", FailFirst: true}, {To: "discard@example.com", AlwaysFail: true}} {
		job, err := client.EnqueueTx(ctx, tx, args, conveyor.EnqueueOptions{Queue: "emails", MaxAttempts: 3})
		if err != nil {
			return err
		}
		ids = append(ids, job.ID)
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- client.Run(workerCtx); close(done) }()
	defer func() { cancel(); <-done }()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			if err == nil { return errors.New("workers stopped before example finished") }
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return errors.New("example timed out")
		case <-ticker.C:
			complete := true
			for _, id := range ids {
				job, err := client.GetJob(ctx, id)
				if err != nil {
					return err
				}
				if job.State != conveyor.StateCompleted && job.State != conveyor.StateDiscarded {
					complete = false
					break
				}
			}
			if !complete {
				continue
			}
			for _, id := range ids {
				job, err := client.GetJob(ctx, id)
				if err != nil {
					return err
				}
				fmt.Printf("job=%d state=%s attempts=%d\n", job.ID, job.State, job.Attempt)
			}
			cancel()
			return <-done
		}
	}
}
