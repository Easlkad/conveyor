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
	Metrics           *Metrics
	Queues            map[string]int
	PollInterval      time.Duration
	ShutdownTimeout   time.Duration
	RetryBase         time.Duration
	RetryMax          time.Duration
	Logger            *slog.Logger
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	RescueInterval    time.Duration
}

type Client struct {
	pool     *pgxpool.Pool
	config   Config
	handlers map[string]workerFunc
	kinds    []string
	running  atomic.Bool
	wakeMu   sync.Mutex
	wake     chan struct{}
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
	if config.LeaseDuration == 0 {
		config.LeaseDuration = 30 * time.Second
	}
	if config.HeartbeatInterval == 0 {
		config.HeartbeatInterval = config.LeaseDuration / 3
	}
	if config.RescueInterval == 0 {
		config.RescueInterval = time.Second
	}
	if config.LeaseDuration < time.Microsecond || config.HeartbeatInterval <= 0 || config.HeartbeatInterval >= config.LeaseDuration || config.RescueInterval <= 0 {
		return nil, errors.New("conveyor: invalid lease/heartbeat/rescue configuration")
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
	c := &Client{pool: pool, config: config, handlers: make(map[string]workerFunc), wake: make(chan struct{})}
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
	RunAt       time.Time
	// UniqueKey is permanent for this kind + queue while the job row exists.
	// An empty key disables deduplication. Conflicts return the original job.
	UniqueKey string
}

const columns = `id, kind, queue, args, state, priority, attempt, max_attempts, run_at, created_at, started_at, finished_at, lease_expires_at, unique_key, output, workflow_id, step_name, compensation`

func scanJob(row pgx.Row) (*Job, error) {
	j := new(Job)
	err := row.Scan(&j.ID, &j.Kind, &j.Queue, &j.Args, &j.State, &j.Priority, &j.Attempt, &j.MaxAttempts, &j.RunAt, &j.CreatedAt, &j.StartedAt, &j.FinishedAt, &j.LeaseExpiresAt, &j.UniqueKey, &j.Output, &j.WorkflowID, &j.StepName, &j.Compensation)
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
	var runAt *time.Time
	if !opts.RunAt.IsZero() {
		runAt = &opts.RunAt
	}
	var key *string
	if opts.UniqueKey != "" {
		key = &opts.UniqueKey
	}
	return scanJob(db.QueryRow(ctx, `INSERT INTO conveyor_jobs (kind,queue,args,priority,max_attempts,run_at,state,unique_key)
 VALUES ($1,$2,$3,$4,$5,COALESCE($6::timestamptz,now()),CASE WHEN $6::timestamptz > now() THEN 'scheduled' ELSE 'available' END,$7)
 ON CONFLICT (kind,queue,unique_key) DO UPDATE SET unique_key=EXCLUDED.unique_key
 RETURNING `+columns, kind, opts.Queue, payload, opts.Priority, opts.MaxAttempts, runAt, key))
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
 ) UPDATE conveyor_jobs j SET state='running', attempt=attempt+1, started_at=now(), finished_at=NULL,
 lease_expires_at=clock_timestamp()+($3::bigint * interval '1 microsecond')
 FROM picked WHERE j.id=picked.id RETURNING j.`+qualifiedColumns(), queue, c.kinds, c.config.LeaseDuration.Microseconds()))
}

func qualifiedColumns() string {
	return `id, j.kind, j.queue, j.args, j.state, j.priority, j.attempt, j.max_attempts, j.run_at, j.created_at, j.started_at, j.finished_at, j.lease_expires_at, j.unique_key, j.output, j.workflow_id, j.step_name, j.compensation`
}

// Run blocks until cancellation and graceful draining. On timeout it cancels
// handler contexts and returns context.DeadlineExceeded. A handler that ignores cancellation
// may continue executing after its lease expires. Handlers must be idempotent.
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
	wg.Add(3)
	go func() { defer wg.Done(); c.listen(fetchCtx) }()
	go func() { defer wg.Done(); c.maintain(fetchCtx) }()
	go func() { defer wg.Done(); c.schedule(fetchCtx) }()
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
		wake := c.wakeup()
		job, err := c.claim(fetchCtx, queue)
		if err != nil {
			if fetchCtx.Err() != nil {
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				c.config.Logger.Error("claim failed", "queue", queue, "error", err)
			}
			if !waitWake(fetchCtx, wake, c.config.PollInterval) {
				return nil
			}
			continue
		}
		if m := c.config.Metrics; m != nil && job.Attempt > 1 {
			m.retries.WithLabelValues(job.Queue, job.Kind).Inc()
		}
		started := time.Now()
		err = c.perform(workCtx, job)
		if m := c.config.Metrics; m != nil {
			m.duration.WithLabelValues(job.Queue, job.Kind).Observe(time.Since(started).Seconds())
		}
		if errors.Is(err, ErrLeaseLost) {
			continue
		}
		// Persistence must outlive fetch/handler cancellation. If it fails, stop
		// fetching and expose the failure rather than pretending the job completed.
		persistCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		finishErr := c.finish(persistCtx, job, err)
		cancel()
		if errors.Is(finishErr, ErrLeaseLost) {
			continue
		}
		if finishErr != nil {
			return fmt.Errorf("conveyor: persist job %d outcome: %w", job.ID, finishErr)
		}
		if m := c.config.Metrics; m != nil {
			outcome := "completed"
			if err != nil {
				outcome = "retryable"
				if job.Attempt >= job.MaxAttempts || IsPermanent(err) {
					outcome = "discarded"
				}
			}
			m.outcomes.WithLabelValues(job.Queue, job.Kind, outcome).Inc()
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
		if job.Attempt >= job.MaxAttempts || IsPermanent(workErr) {
			state = StateDiscarded
		} else {
			delay = backoff(job.Attempt, c.config.RetryBase, c.config.RetryMax)
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE conveyor_jobs SET state=$3,
 run_at=CASE WHEN $3='retryable' THEN now()+($4::bigint * interval '1 microsecond') ELSE run_at END,
 finished_at=CASE WHEN $3 IN ('completed','discarded') THEN now() ELSE NULL END, lease_expires_at=NULL,
 output=CASE WHEN $3='completed' THEN $5::jsonb ELSE NULL END
 WHERE id=$1 AND attempt=$2 AND state='running' AND lease_expires_at > clock_timestamp()`, job.ID, job.Attempt, state, delay.Microseconds(), job.Output)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}
	if workErr != nil {
		if _, err = tx.Exec(ctx, `INSERT INTO conveyor_job_errors(job_id,attempt,error) VALUES ($1,$2,$3)`, job.ID, job.Attempt, workErr.Error()); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks a handler error as final: the job is discarded without
// further attempts, whatever its MaxAttempts, and a workflow it belongs to
// starts compensating. Use it for outcomes a retry cannot change, such as a
// declined request; plain errors stay retryable.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

// IsPermanent reports whether err, or an error it wraps, came from Permanent.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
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
