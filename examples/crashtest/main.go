// Command crashtest kills and restarts actual worker processes against an
// isolated Postgres schema. It verifies durable jobs and idempotent DB effects.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type args struct {
	Number int `json:"number"`
}

func (args) Kind() string { return "crash_effect" }

func main() {
	jobs := flag.Int("jobs", 100000, "number of durable jobs")
	processes := flag.Int("workers", 4, "worker process count")
	concurrency := flag.Int("concurrency", 16, "handlers per process")
	kills := flag.Int("kills", 20, "random kill/restart cycles")
	seed := flag.Int64("seed", 42, "coordinator random seed")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall deadline")
	worker := flag.Bool("worker", false, "internal child mode")
	schema := flag.String("schema", "", "internal isolated schema")
	flag.Parse()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var err error
	if *worker {
		err = runWorker(ctx, *schema, *concurrency)
	} else {
		if *jobs < 1 || *processes < 1 || *concurrency < 1 || *kills < 1 {
			err = errors.New("jobs/workers/concurrency/kills must be positive")
		} else {
			deadline, stop := context.WithTimeout(ctx, *timeout)
			err = runCoordinator(deadline, *jobs, *processes, *concurrency, *kills, *seed)
			stop()
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func openPool(ctx context.Context, schema string) (*pgxpool.Pool, error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if schema != "" {
		config.ConnConfig.RuntimeParams["search_path"] = schema
	}
	config.MaxConns = 20
	return pgxpool.NewWithConfig(ctx, config)
}

func runWorker(ctx context.Context, schema string, concurrency int) error {
	if schema == "" {
		return errors.New("worker requires isolated schema")
	}
	pool, err := openPool(ctx, schema)
	if err != nil {
		return err
	}
	defer pool.Close()
	var workers conveyor.Workers
	err = conveyor.Register(&workers, func(ctx context.Context, j *conveyor.TypedJob[args]) error {
		// The ledger and effect commit atomically. A second attempt sees the same
		// effect key; ON CONFLICT keeps the business result effectively once.
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(context.Background())
		if _, err = tx.Exec(ctx, `INSERT INTO crash_attempts(job_id,attempt) VALUES ($1,$2)`, j.ID, j.Attempt); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO crash_effects(job_id,number) VALUES ($1,$2) ON CONFLICT(job_id) DO NOTHING`, j.ID, j.Args.Number); err != nil {
			return err
		}
		if err = tx.Commit(ctx); err != nil {
			return err
		}
		// Deliberate crash window: effect committed, queue result not yet persisted.
		timer := time.NewTimer(5 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	})
	if err != nil {
		return err
	}
	client, err := conveyor.NewClient(pool, &workers, conveyor.Config{
		Queues: map[string]int{"default": concurrency}, LeaseDuration: 2 * time.Second,
		HeartbeatInterval: 400 * time.Millisecond, RescueInterval: 100 * time.Millisecond,
		PollInterval: 50 * time.Millisecond, ShutdownTimeout: 5 * time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		return err
	}
	return client.Run(ctx)
}

type child struct {
	cmd  *exec.Cmd
	done chan error
}

func spawn(ctx context.Context, schema string, concurrency int) (*child, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, executable, "-worker", "-schema", schema, "-concurrency", strconv.Itoa(concurrency))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	ch := &child{cmd: cmd, done: make(chan error, 1)}
	go func() { ch.done <- cmd.Wait() }()
	return ch, nil
}
func kill(ch *child) error {
	if ch == nil {
		return nil
	}
	if err := ch.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	<-ch.done
	return nil
}

func runCoordinator(ctx context.Context, jobs, processes, concurrency, kills int, seed int64) error {
	started := time.Now()
	admin, err := openPool(ctx, "")
	if err != nil {
		return err
	}
	defer admin.Close()
	schema := fmt.Sprintf("conveyor_crash_%d", time.Now().UnixNano())
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		return err
	}
	// Preserve failures for inspection; drop only this run's successful schema.
	success := false
	defer func() {
		if !success {
			fmt.Fprintln(os.Stderr, "failure schema preserved:", schema)
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			fmt.Fprintln(os.Stderr, "schema cleanup:", err)
		}
	}()
	pool, err := openPool(ctx, schema)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err = conveyor.Migrate(ctx, pool); err != nil {
		return err
	}
	if _, err = pool.Exec(ctx, `CREATE TABLE crash_effects(job_id bigint PRIMARY KEY REFERENCES conveyor_jobs(id),number integer NOT NULL);
 CREATE TABLE crash_attempts(job_id bigint REFERENCES conveyor_jobs(id),attempt integer NOT NULL,PRIMARY KEY(job_id,attempt));`); err != nil {
		return err
	}
	rows := pgx.CopyFromSlice(jobs, func(i int) ([]any, error) {
		payload, err := json.Marshal(args{Number: i})
		return []any{"crash_effect", "default", payload, 1000}, err
	})
	inserted, err := pool.CopyFrom(ctx, pgx.Identifier{"conveyor_jobs"}, []string{"kind", "queue", "args", "max_attempts"}, rows)
	if err != nil {
		return err
	}
	if inserted != int64(jobs) {
		return fmt.Errorf("inserted %d / %d", inserted, jobs)
	}
	fmt.Printf("schema=%s jobs=%d processes=%d concurrency=%d kills=%d seed=%d\n", schema, jobs, processes, concurrency, kills, seed)
	children := make([]*child, processes)
	defer func() {
		for _, ch := range children {
			if err := kill(ch); err != nil {
				fmt.Fprintln(os.Stderr, "worker cleanup:", err)
			}
		}
	}()
	for i := range children {
		children[i], err = spawn(ctx, schema, concurrency)
		if err != nil {
			return err
		}
	}
	// Ensure effects and active jobs exist before injecting the first crash.
	for {
		var effects, running int
		err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM crash_effects),(SELECT count(*) FROM conveyor_jobs WHERE state='running')`).Scan(&effects, &running)
		if err != nil {
			return err
		}
		if effects > 0 && running > 0 {
			break
		}
		if !sleep(ctx, 10*time.Millisecond) {
			return ctx.Err()
		}
	}
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < kills; i++ {
		if !sleep(ctx, time.Duration(40+rng.Intn(210))*time.Millisecond) {
			return ctx.Err()
		}
		index := rng.Intn(processes)
		if err = kill(children[index]); err != nil {
			return err
		}
		children[index] = nil
		children[index], err = spawn(ctx, schema, concurrency)
		if err != nil {
			return err
		}
	}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	progress := time.Now()
	for {
		var completed, discarded int
		err = pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE state='completed'),count(*) FILTER(WHERE state='discarded') FROM conveyor_jobs`).Scan(&completed, &discarded)
		if err != nil {
			return err
		}
		if discarded > 0 {
			return fmt.Errorf("discarded jobs: %d", discarded)
		}
		if completed == jobs {
			break
		}
		if time.Since(progress) > 10*time.Second {
			fmt.Printf("completed=%d/%d\n", completed, jobs)
			progress = time.Now()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	var total, effects, retried, duplicateEffects, missing, mismatches, expired int
	err = pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM conveyor_jobs), (SELECT count(*) FROM crash_effects),
 (SELECT count(*) FROM conveyor_jobs WHERE attempt>1),
 (SELECT count(*) FROM (SELECT job_id FROM crash_attempts GROUP BY job_id HAVING count(*)>1) d),
 (SELECT count(*) FROM conveyor_jobs j LEFT JOIN crash_effects e ON e.job_id=j.id WHERE e.job_id IS NULL),
 (SELECT count(*) FROM conveyor_jobs j JOIN crash_effects e ON e.job_id=j.id WHERE e.number<>(j.args->>'number')::integer),
 (SELECT count(*) FROM conveyor_job_errors WHERE error='worker lease expired')`).Scan(&total, &effects, &retried, &duplicateEffects, &missing, &mismatches, &expired)
	if err != nil {
		return err
	}
	if total != jobs || effects != jobs || missing != 0 || mismatches != 0 || retried == 0 || duplicateEffects == 0 || expired == 0 {
		return fmt.Errorf("invalid result: jobs=%d effects=%d retried=%d repeated_effect_attempts=%d missing=%d mismatches=%d lease_expiries=%d", total, effects, retried, duplicateEffects, missing, mismatches, expired)
	}
	fmt.Printf("PASS jobs=%d effects=%d lost=%d retried_jobs=%d repeated_effect_jobs=%d lease_expiries=%d duration=%s\n", total, effects, missing, retried, duplicateEffects, expired, time.Since(started).Round(time.Millisecond))
	success = true
	return nil
}

func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
