package conveyor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Config controls worker execution. Limits apply per Client, not globally.
type Config struct {
	Queues          map[string]int
	PollInterval    time.Duration
	ShutdownTimeout time.Duration
	RetryBase       time.Duration
	RetryMax        time.Duration
	Logger          *slog.Logger
}

type Client struct {
	pool     *pgxpool.Pool
	config   Config
	handlers map[string]workerFunc
	kinds    []string
	running  atomic.Bool
}

// NewClient accepts a caller-owned pool. An empty Workers registry is valid for
// enqueue-only clients. Run requires at least one registered worker.
func NewClient(pool *pgxpool.Pool, workers *Workers, config Config) (*Client, error) {
	if pool == nil {
		return nil, errors.New("conveyor: pool is required")
	}
	if config.PollInterval == 0 {
		config.PollInterval = 250 * time.Millisecond
	}
	if config.ShutdownTimeout == 0 {
		config.ShutdownTimeout = 30 * time.Second
	}
	if config.RetryBase == 0 {
		config.RetryBase = time.Second
	}
	if config.RetryMax == 0 {
		config.RetryMax = time.Hour
	}
	if config.PollInterval < 0 || config.ShutdownTimeout < 0 || config.RetryBase < 0 || config.RetryMax < config.RetryBase {
		return nil, errors.New("conveyor: invalid duration configuration")
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	queues := make(map[string]int)
	if len(config.Queues) == 0 {
		queues["default"] = 1
	}
	for name, concurrency := range config.Queues {
		if name == "" || concurrency < 1 {
			return nil, errors.New("conveyor: queue name and positive concurrency required")
		}
		queues[name] = concurrency
	}
	config.Queues = queues
	c := &Client{pool: pool, config: config, handlers: make(map[string]workerFunc)}
	if workers != nil {
		workers.mu.RLock()
		defer workers.mu.RUnlock()
		for kind, handler := range workers.handlers {
			c.handlers[kind] = handler
			c.kinds = append(c.kinds, kind)
		}
	}
	return c, nil
}

type EnqueueOptions struct {
	Queue       string
	Priority    int
	MaxAttempts int
}

const columns = `id, kind, queue, args, state, priority, attempt, max_attempts, run_at, created_at, started_at, finished_at`

func scanJob(row pgx.Row) (*Job, error) {
	j := new(Job)
	err := row.Scan(&j.ID, &j.Kind, &j.Queue, &j.Args, &j.State, &j.Priority, &j.Attempt, &j.MaxAttempts, &j.RunAt, &j.CreatedAt, &j.StartedAt, &j.FinishedAt)
	return j, err
}

// Enqueue persists a job independently of the application's transaction.
func (c *Client) Enqueue(ctx context.Context, args Args, opts EnqueueOptions) (*Job, error) {
	return enqueue(ctx, c.pool, args, opts)
}

// EnqueueTx participates in the caller's pgx transaction without committing it.
// Application writes and the job become visible atomically on commit.
func (c *Client) EnqueueTx(ctx context.Context, tx pgx.Tx, args Args, opts EnqueueOptions) (*Job, error) {
	if tx == nil {
		return nil, errors.New("conveyor: transaction is required")
	}
	return enqueue(ctx, tx, args, opts)
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func enqueue(ctx context.Context, db queryer, args Args, opts EnqueueOptions) (*Job, error) {
	kind, err := argsKind(args)
	if err != nil {
		return nil, err
	}
	payload, err := marshalArgs(args)
	if err != nil {
		return nil, err
	}
	if opts.Queue == "" {
		opts.Queue = "default"
	}
	if opts.MaxAttempts == 0 {
		opts.MaxAttempts = 25
	}
	if opts.MaxAttempts < 1 {
		return nil, errors.New("conveyor: max attempts must be positive")
	}
	return scanJob(db.QueryRow(ctx, `INSERT INTO conveyor_jobs (kind,queue,args,priority,max_attempts) VALUES ($1,$2,$3,$4,$5) RETURNING `+columns, kind, opts.Queue, payload, opts.Priority, opts.MaxAttempts))
}

// GetJob retrieves persisted metadata; missing IDs return pgx.ErrNoRows.
func (c *Client) GetJob(ctx context.Context, id int64) (*Job, error) {
	return scanJob(c.pool.QueryRow(ctx, `SELECT `+columns+` FROM conveyor_jobs WHERE id=$1`, id))
}

func (c *Client) claim(ctx context.Context, queue string) (*Job, error) {
	return scanJob(c.pool.QueryRow(ctx, `WITH picked AS (
 SELECT id FROM conveyor_jobs
 WHERE queue=$1 AND kind=ANY($2::text[]) AND state IN ('available','retryable')
 AND run_at <= now() AND attempt < max_attempts
 ORDER BY priority, run_at, id FOR UPDATE SKIP LOCKED LIMIT 1
 ) UPDATE conveyor_jobs j SET state='running', attempt=attempt+1, started_at=now(), finished_at=NULL
 FROM picked WHERE j.id=picked.id RETURNING j.`+qualifiedColumns(), queue, c.kinds))
}

func qualifiedColumns() string {
	return `id, j.kind, j.queue, j.args, j.state, j.priority, j.attempt, j.max_attempts, j.run_at, j.created_at, j.started_at, j.finished_at`
}

// Run blocks until cancellation and graceful draining. On timeout it cancels
// handler contexts and returns context.DeadlineExceeded. A handler that ignores cancellation
// retains its running job until it returns; it is never concurrently requeued.
func (c *Client) Run(ctx context.Context) error {
	if len(c.handlers) == 0 {
		return errors.New("conveyor: no workers registered")
	}
	if !c.running.CompareAndSwap(false, true) {
		return errors.New("conveyor: client already running")
	}
	fetchCtx, stop := context.WithCancel(ctx)
	defer stop()
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	failures := make(chan error, 1)
	for queue, concurrency := range c.config.Queues {
		for i := 0; i < concurrency; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := c.loop(fetchCtx, workCtx, queue); err != nil {
					select {
					case failures <- err:
					default:
					}
					stop()
				}
			}()
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); cancelWork(); c.running.Store(false); close(done) }()
	select {
	case <-fetchCtx.Done():
	case <-done:
	}
	timer := time.NewTimer(c.config.ShutdownTimeout)
	defer timer.Stop()
	select {
	case <-done:
		select {
		case err := <-failures:
			return err
		default:
			return nil
		}
	case <-timer.C:
		cancelWork()
		return fmt.Errorf("conveyor: shutdown timed out: %w", context.DeadlineExceeded)
	}
}

func (c *Client) loop(fetchCtx, workCtx context.Context, queue string) error {
	for fetchCtx.Err() == nil {
		job, err := c.claim(fetchCtx, queue)
		if err != nil {
			if fetchCtx.Err() != nil {
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				c.config.Logger.Error("claim failed", "queue", queue, "error", err)
			}
			if !pause(fetchCtx, c.config.PollInterval) {
				return nil
			}
			continue
		}
		err = execute(workCtx, c.handlers[job.Kind], job)
		// Persistence must outlive fetch/handler cancellation. If it fails, stop
		// fetching and expose the failure rather than pretending the job completed.
		persistCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		finishErr := c.finish(persistCtx, job, err)
		cancel()
		if finishErr != nil {
			return fmt.Errorf("conveyor: persist job %d outcome: %w", job.ID, finishErr)
		}
		if err != nil {
			c.config.Logger.Warn("job failed", "id", job.ID, "attempt", job.Attempt, "error", err)
		}
	}
	return nil
}

func execute(ctx context.Context, handler workerFunc, job *Job) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("worker panic: %v", v)
		}
	}()
	return handler(ctx, job)
}

func (c *Client) finish(ctx context.Context, job *Job, workErr error) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	state := StateCompleted
	delay := time.Duration(0)
	if workErr != nil {
		state = StateRetryable
		if job.Attempt >= job.MaxAttempts {
			state = StateDiscarded
		} else {
			delay = backoff(job.Attempt, c.config.RetryBase, c.config.RetryMax)
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE conveyor_jobs SET state=$3,
 run_at=CASE WHEN $3='retryable' THEN now()+($4::bigint * interval '1 microsecond') ELSE run_at END,
 finished_at=CASE WHEN $3 IN ('completed','discarded') THEN now() ELSE NULL END
 WHERE id=$1 AND attempt=$2 AND state='running'`, job.ID, job.Attempt, state, delay.Microseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("job no longer owned by this attempt")
	}
	if workErr != nil {
		if _, err = tx.Exec(ctx, `INSERT INTO conveyor_job_errors(job_id,attempt,error) VALUES ($1,$2,$3)`, job.ID, job.Attempt, workErr.Error()); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// Equal jitter keeps delays within [exponential/2, exponential], capped at max.
func backoff(attempt int, base, max time.Duration) time.Duration {
	delay := base
	for i := 1; i < attempt && delay < max; i++ {
		if delay > max/2 {
			delay = max
			break
		}
		delay *= 2
	}
	if delay > max {
		delay = max
	}
	half := delay / 2
	return half + time.Duration(rand.Int64N(int64(delay-half)+1))
}

func pause(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
