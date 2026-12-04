// Command benchmark measures a warmed single-process backlog drain, with a
// no-op typed handler and real durable completion writes to Postgres.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type args struct {
	Number int `json:"number"`
}

func (args) Kind() string { return "benchmark_noop" }

type percentiles struct {
	P50 float64 `json:"p50_ms"`
	P99 float64 `json:"p99_ms"`
}
type result struct {
	Workers       int         `json:"workers"`
	Trial         int         `json:"trial"`
	PoolMax       int32       `json:"pool_max_connections"`
	Jobs          int         `json:"jobs"`
	DrainMS       float64     `json:"drain_ms"`
	JobsPerSecond float64     `json:"jobs_per_second"`
	Wait          percentiles `json:"release_to_claim"`
	Completion    percentiles `json:"release_to_completion"`
	Service       percentiles `json:"claim_to_completion"`
}
type report struct {
	RecordedAt time.Time         `json:"recorded_at"`
	GoVersion  string            `json:"go_version"`
	Platform   string            `json:"platform"`
	CPUs       int               `json:"visible_logical_cpus"`
	GOMAXPROCS int               `json:"gomaxprocs"`
	CPU        string            `json:"cpu"`
	Memory     string            `json:"visible_memory"`
	Hardware   string            `json:"hardware_notes"`
	Postgres   string            `json:"postgres_version"`
	Settings   map[string]string `json:"postgres_settings"`
	WarmupJobs int               `json:"warmup_jobs_per_trial"`
	Results    []result          `json:"results"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	jobs := flag.Int("jobs", 5000, "measured jobs per trial")
	workerList := flag.String("workers", "1,4,16,64", "worker goroutine counts (one process)")
	repeats := flag.Int("repeats", 3, "trials per worker count")
	warmup := flag.Int("warmup", 200, "warmup jobs per trial")
	output := flag.String("output", "", "JSON file (default stdout)")
	hardware := flag.String("hardware", "unspecified", "host/storage/virtualization notes")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall deadline")
	flag.Parse()
	workers, err := parseWorkers(*workerList)
	if err != nil {
		return err
	}
	if *jobs < 1 || *warmup < 1 || *repeats < 1 || *timeout <= 0 {
		return errors.New("jobs, warmup, repeats and timeout must be positive")
	}
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return errors.New("set DATABASE_URL")
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, *timeout)
	defer cancel()
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer admin.Close()
	r := report{RecordedAt: time.Now().UTC(), GoVersion: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH, CPUs: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0), CPU: procValue("/proc/cpuinfo", "model name"), Memory: procValue("/proc/meminfo", "MemTotal"), Hardware: *hardware, WarmupJobs: *warmup, Settings: map[string]string{}}
	if err = admin.QueryRow(ctx, `SELECT version()`).Scan(&r.Postgres); err != nil {
		return err
	}
	for _, name := range []string{"fsync", "synchronous_commit", "full_page_writes", "shared_buffers", "max_connections"} {
		var value string
		if err = admin.QueryRow(ctx, `SELECT current_setting($1)`, name).Scan(&value); err != nil {
			return err
		}
		r.Settings[name] = value
	}
	// Trial-major ordering reduces bias from doing all repetitions of one size first.
	for trial := 1; trial <= *repeats; trial++ {
		for _, count := range workers {
			res, e := runTrial(ctx, admin, databaseURL, *jobs, *warmup, count, trial)
			if e != nil {
				return e
			}
			r.Results = append(r.Results, res)
			fmt.Fprintf(os.Stderr, "workers=%d trial=%d jobs/s=%.1f wait p50/p99=%.2f/%.2fms completion p50/p99=%.2f/%.2fms\n", count, trial, res.JobsPerSecond, res.Wait.P50, res.Wait.P99, res.Completion.P50, res.Completion.P99)
		}
	}
	var writer io.Writer = os.Stdout
	if *output != "" {
		file, e := os.Create(*output)
		if e != nil {
			return e
		}
		defer file.Close()
		writer = file
	}
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(r)
}

func parseWorkers(raw string) ([]int, error) {
	var out []int
	seen := map[int]bool{}
	for _, part := range strings.Split(raw, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n < 1 || n > 256 || seen[n] {
			return nil, errors.New("workers must contain distinct integers in 1..256")
		}
		seen[n] = true
		out = append(out, n)
	}
	return out, nil
}
func procValue(path, key string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return "unavailable"
	}
	for _, line := range strings.Split(string(b), "\n") {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) == 2 && strings.TrimSpace(parts[0]) == key {
			return strings.TrimSpace(parts[1])
		}
	}
	return "unavailable"
}

func runTrial(ctx context.Context, admin *pgxpool.Pool, databaseURL string, jobs, warmup, workers, trial int) (res result, retErr error) {
	schema := fmt.Sprintf("conveyor_bench_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+pgx.Identifier{schema}.Sanitize()); err != nil {
		return res, err
	}
	defer func() {
		if retErr != nil {
			fmt.Fprintln(os.Stderr, "Failed benchmark schema preserved:", schema)
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, `DROP SCHEMA `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			retErr = err
		}
	}()
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return res, err
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.MaxConns = int32(workers + 4)
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return res, err
	}
	defer pool.Close()
	if err = conveyor.Migrate(ctx, pool); err != nil {
		return res, err
	}
	var registry conveyor.Workers
	if err = conveyor.Register(&registry, func(ctx context.Context, j *conveyor.TypedJob[args]) error { return ctx.Err() }); err != nil {
		return res, err
	}
	client, err := conveyor.NewClient(pool, &registry, conveyor.Config{Queues: map[string]int{"benchmark": workers}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		return res, err
	}
	workerCtx, stopWorkers := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- client.Run(workerCtx) }()
	defer func() {
		stopWorkers()
		if err := <-done; err != nil && retErr == nil {
			retErr = err
		}
	}()
	if err = load(ctx, pool, warmup, "warmup", false); err != nil {
		return res, err
	}
	if err = waitCompleted(ctx, pool, warmup, "warmup"); err != nil {
		return res, err
	}
	if err = load(ctx, pool, jobs, "measured", true); err != nil {
		return res, err
	}
	// A single transaction publishes the backlog. The DB clock is the common
	// source for release, claim and completion; producer and DB clock skew is absent.
	tx, err := pool.Begin(ctx)
	if err != nil {
		return res, err
	}
	defer tx.Rollback(context.Background())
	var release time.Time
	if err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&release); err != nil {
		return res, err
	}
	if _, err = tx.Exec(ctx, `UPDATE conveyor_jobs SET state='available',run_at=$1 WHERE args->>'phase'='measured'`, release); err != nil {
		return res, err
	}
	if err = tx.Commit(ctx); err != nil {
		return res, err
	}
	if err = waitCompleted(ctx, pool, jobs, "measured"); err != nil {
		return res, err
	}
	rows, err := pool.Query(ctx, `SELECT (args->>'number')::int,attempt,started_at,finished_at FROM conveyor_jobs WHERE args->>'phase'='measured' ORDER BY (args->>'number')::int`)
	if err != nil {
		return res, err
	}
	defer rows.Close()
	waits := make([]float64, 0, jobs)
	completions := make([]float64, 0, jobs)
	services := make([]float64, 0, jobs)
	var last time.Time
	for rows.Next() {
		var number, attempt int
		var started, finished time.Time
		if err = rows.Scan(&number, &attempt, &started, &finished); err != nil {
			return res, err
		}
		if number != len(waits) || attempt != 1 || started.Before(release) || finished.Before(started) {
			return res, errors.New("invalid, missing or retried benchmark job")
		}
		waits = append(waits, float64(started.Sub(release))/float64(time.Millisecond))
		completions = append(completions, float64(finished.Sub(release))/float64(time.Millisecond))
		services = append(services, float64(finished.Sub(started))/float64(time.Millisecond))
		if finished.After(last) {
			last = finished
		}
	}
	if err = rows.Err(); err != nil {
		return res, err
	}
	if len(waits) != jobs {
		return res, errors.New("job count mismatch")
	}
	var errorsCount int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_job_errors`).Scan(&errorsCount); err != nil {
		return res, err
	}
	if errorsCount != 0 {
		return res, errors.New("unexpected job errors")
	}
	seconds := last.Sub(release).Seconds()
	if seconds <= 0 {
		return res, errors.New("invalid measurement duration")
	}
	return result{Workers: workers, Trial: trial, PoolMax: config.MaxConns, Jobs: jobs, DrainMS: seconds * 1000, JobsPerSecond: float64(jobs) / seconds, Wait: quantiles(waits), Completion: quantiles(completions), Service: quantiles(services)}, nil
}

func load(ctx context.Context, pool *pgxpool.Pool, count int, phase string, scheduled bool) error {
	state := "available"
	runAt := time.Now()
	if scheduled {
		state = "scheduled"
		runAt = runAt.Add(24 * time.Hour)
	}
	_, err := pool.CopyFrom(ctx, pgx.Identifier{"conveyor_jobs"}, []string{"kind", "queue", "args", "state", "run_at", "max_attempts"}, pgx.CopyFromSlice(count, func(i int) ([]any, error) {
		return []any{"benchmark_noop", "benchmark", fmt.Sprintf(`{"number":%d,"phase":%q}`, i, phase), state, runAt, 1}, nil
	}))
	return err
}
func waitCompleted(ctx context.Context, pool *pgxpool.Pool, count int, phase string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var completed, failed int
		if err := pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE state='completed'),count(*) FILTER(WHERE state IN ('discarded','cancelled')) FROM conveyor_jobs WHERE args->>'phase'=$1`, phase).Scan(&completed, &failed); err != nil {
			return err
		}
		if failed > 0 {
			return errors.New("benchmark job failed")
		}
		if completed == count {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Nearest-rank percentiles: rank=ceil(p*N), index=rank-1. Never average
// percentiles across jobs or trials; the report preserves each trial separately.
func quantiles(values []float64) percentiles {
	sort.Float64s(values)
	if len(values) == 0 {
		return percentiles{}
	}
	return percentiles{P50: values[int(math.Ceil(.50*float64(len(values))))-1], P99: values[int(math.Ceil(.99*float64(len(values))))-1]}
}
