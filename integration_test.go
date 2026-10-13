package conveyor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Each test gets a private schema: tests never truncate a user's queue.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("Postgres integration test skipped: set DATABASE_URL to run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("conveyor_test_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, `CREATE SCHEMA `+pgx.Identifier{schema}.Sanitize()); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, `DROP SCHEMA `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			t.Error(err)
		}
		admin.Close()
	})
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.MaxConns = 12
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err = Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

func testClient(t *testing.T, pool *pgxpool.Pool, workers *Workers, config Config) *Client {
	t.Helper()
	if config.PollInterval == 0 {
		config.PollInterval = 5 * time.Millisecond
	}
	if config.RetryBase == 0 {
		config.RetryBase = 10 * time.Millisecond
	}
	if config.RetryMax == 0 {
		config.RetryMax = 40 * time.Millisecond
	}
	config.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	c, err := NewClient(pool, workers, config)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition timed out")
}

func startClient(t *testing.T, c *Client) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("worker shutdown timed out")
		}
	})
	return cancel, done
}

func TestPostgresMigrationAndTransactionalEnqueue(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := Migrate(ctx, pool); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	c := testClient(t, pool, nil, Config{})
	if _, err := pool.Exec(ctx, `CREATE TABLE orders(id bigint PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	for _, commit := range []bool{false, true} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(ctx, `INSERT INTO orders VALUES(1)`); err != nil {
			t.Fatal(err)
		}
		j, err := c.EnqueueTx(ctx, tx, testArgs{Value: 7}, EnqueueOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = c.GetJob(ctx, j.ID); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("uncommitted job visible: %v", err)
		}
		if commit {
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		var orders int
		if err = pool.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&orders); err != nil {
			t.Fatal(err)
		}
		_, err = c.GetJob(ctx, j.ID)
		if commit && (err != nil || orders != 1) {
			t.Fatalf("commit: %d %v", orders, err)
		}
		if !commit && (!errors.Is(err, pgx.ErrNoRows) || orders != 0) {
			t.Fatalf("rollback: %d %v", orders, err)
		}
	}
	if _, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{MaxAttempts: -1}); err == nil {
		t.Fatal("negative attempts allowed")
	}
}

func TestPostgresConcurrentClientsAndQueueLimits(t *testing.T) {
	pool := testPool(t)
	var workers Workers
	var mu sync.Mutex
	seen := make(map[int64]int)
	active := map[string]int{}
	peaks := map[string]int{}
	handler := func(_ context.Context, j *TypedJob[testArgs]) error {
		mu.Lock()
		seen[j.ID]++
		active[j.Queue]++
		if active[j.Queue] > peaks[j.Queue] {
			peaks[j.Queue] = active[j.Queue]
		}
		mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		mu.Lock()
		active[j.Queue]--
		mu.Unlock()
		return nil
	}
	if err := Register(&workers, handler); err != nil {
		t.Fatal(err)
	}
	c1 := testClient(t, pool, &workers, Config{Queues: map[string]int{"a": 2}})
	c2 := testClient(t, pool, &workers, Config{Queues: map[string]int{"a": 2, "b": 1}})
	for i := 0; i < 60; i++ {
		queue := "a"
		if i%3 == 0 {
			queue = "b"
		}
		if _, err := c1.Enqueue(context.Background(), testArgs{Value: i}, EnqueueOptions{Queue: queue}); err != nil {
			t.Fatal(err)
		}
	}
	cancel1, _ := startClient(t, c1)
	cancel2, _ := startClient(t, c2)
	waitFor(t, func() bool {
		var n int
		err := pool.QueryRow(context.Background(), `SELECT count(*) FROM conveyor_jobs WHERE state='completed'`).Scan(&n)
		return err == nil && n == 60
	})
	cancel1()
	cancel2()
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 60 {
		t.Fatalf("jobs processed: %d", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("duplicate job %d: %d", id, n)
		}
	}
	if peaks["a"] > 4 || peaks["b"] > 1 || peaks["a"] < 2 {
		t.Fatalf("queue peaks: %v", peaks)
	}
}

func TestPostgresPriorityAndSkipLocked(t *testing.T) {
	pool := testPool(t)
	var workers Workers
	if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{})
	ctx := context.Background()
	low, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{Priority: 10})
	if err != nil {
		t.Fatal(err)
	}
	high, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{Priority: -10})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT id FROM conveyor_jobs WHERE id=$1 FOR UPDATE`, high.ID); err != nil {
		t.Fatal(err)
	}
	claimCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	got, err := c.claim(claimCtx, "default")
	if err != nil || got.ID != low.ID {
		t.Fatalf("skip locked: %v %v", got, err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	got, err = c.claim(ctx, "default")
	if err != nil || got.ID != high.ID {
		t.Fatalf("priority: %v %v", got, err)
	}
	// Without held locks, the priority order must beat insertion order.
	low, err = c.Enqueue(ctx, testArgs{}, EnqueueOptions{Priority: 10})
	if err != nil {
		t.Fatal(err)
	}
	high, err = c.Enqueue(ctx, testArgs{}, EnqueueOptions{Priority: -10})
	if err != nil {
		t.Fatal(err)
	}
	got, err = c.claim(ctx, "default")
	if err != nil || got.ID != high.ID {
		t.Fatalf("priority order: %v %v", got, err)
	}
	got, err = c.claim(ctx, "default")
	if err != nil || got.ID != low.ID {
		t.Fatalf("remaining: %v %v", got, err)
	}
}

func TestPostgresRetryDiscardAndPanic(t *testing.T) {
	pool := testPool(t)
	var workers Workers
	if err := Register(&workers, func(_ context.Context, j *TypedJob[testArgs]) error {
		if j.Args.Value == 1 && j.Attempt == 1 {
			return errors.New("transient")
		}
		if j.Args.Value == 2 {
			return errors.New("permanent")
		}
		if j.Args.Value == 3 {
			panic("panic failure")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{})
	ids := make([]int64, 3)
	for i := 1; i <= 3; i++ {
		j, err := c.Enqueue(context.Background(), testArgs{Value: i}, EnqueueOptions{MaxAttempts: 3})
		if err != nil {
			t.Fatal(err)
		}
		ids[i-1] = j.ID
	}
	_, _ = startClient(t, c)
	waitFor(t, func() bool {
		var n int
		err := pool.QueryRow(context.Background(), `SELECT count(*) FROM conveyor_jobs WHERE state IN ('completed','discarded')`).Scan(&n)
		return err == nil && n == 3
	})
	for i, id := range ids {
		j, err := c.GetJob(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		wantState, wantAttempt, wantErrors := StateDiscarded, 3, 3
		if i == 0 {
			wantState, wantAttempt, wantErrors = StateCompleted, 2, 1
		}
		var count int
		if err = pool.QueryRow(context.Background(), `SELECT count(*) FROM conveyor_job_errors WHERE job_id=$1`, id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if j.State != wantState || j.Attempt != wantAttempt || count != wantErrors || j.FinishedAt == nil {
			t.Fatalf("job %+v errors %d", j, count)
		}
	}
}

func TestPostgresRetryDueTimeAndUnknownKind(t *testing.T) {
	pool := testPool(t)
	var workers Workers
	if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{RetryBase: time.Second, RetryMax: time.Second})
	ctx := context.Background()
	j, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.claim(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	if err = c.finish(ctx, got, errors.New("retry")); err != nil {
		t.Fatal(err)
	}
	retry, err := c.GetJob(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retry.State != StateRetryable || retry.RunAt.Sub(j.RunAt) < 500*time.Millisecond {
		t.Fatalf("retry: %+v", retry)
	}
	if _, err = c.claim(ctx, "default"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("early claim: %v", err)
	}
	if _, err = c.Enqueue(ctx, badArgs{}, EnqueueOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = c.claim(ctx, "default"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unknown kind claimed: %v", err)
	}
	if _, err = pool.Exec(ctx, `UPDATE conveyor_jobs SET run_at=now() WHERE id=$1`, j.ID); err != nil {
		t.Fatal(err)
	}
	got, err = c.claim(ctx, "default")
	if err != nil || got.Attempt != 2 {
		t.Fatalf("due claim: %+v %v", got, err)
	}
}

func TestPostgresGracefulShutdown(t *testing.T) {
	pool := testPool(t)
	var workers Workers
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	if err := Register(&workers, func(ctx context.Context, _ *TypedJob[testArgs]) error {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{ShutdownTimeout: time.Second})
	j, err := c.Enqueue(context.Background(), testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startClient(t, c)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker not started")
	}
	cancel()
	if _, err = c.Enqueue(context.Background(), testArgs{}, EnqueueOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		t.Fatalf("did not drain: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown stuck")
	}
	waitFor(t, func() bool { return !c.running.Load() })
	got, err := c.GetJob(context.Background(), j.ID)
	if err != nil || got.State != StateCompleted || calls.Load() != 1 {
		t.Fatalf("drain: %+v %v calls=%d", got, err, calls.Load())
	}
}

func TestPostgresShutdownTimeout(t *testing.T) {
	pool := testPool(t)
	var workers Workers
	started := make(chan struct{})
	cancelled := make(chan struct{})
	if err := Register(&workers, func(ctx context.Context, _ *TypedJob[testArgs]) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{ShutdownTimeout: 30 * time.Millisecond})
	j, err := c.Enqueue(context.Background(), testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker not started")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timeout: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no timeout")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("handler context not cancelled")
	}
	waitFor(t, func() bool { return !c.running.Load() })
	got, err := c.GetJob(context.Background(), j.ID)
	if err != nil || got.State != StateRetryable {
		t.Fatalf("timeout job: %+v %v", got, err)
	}
}

func TestPostgresConfigAndInvalidPayload(t *testing.T) {
	pool := testPool(t)
	for _, cfg := range []Config{{Queues: map[string]int{"q": 0}}, {PollInterval: -1}, {RetryBase: time.Second, RetryMax: time.Millisecond}} {
		if _, err := NewClient(pool, nil, cfg); err == nil {
			t.Fatal("invalid config accepted")
		}
	}
	if _, err := NewClient(nil, nil, Config{}); err == nil {
		t.Fatal("nil pool accepted")
	}
	c := testClient(t, pool, nil, Config{})
	if err := c.Run(context.Background()); err == nil {
		t.Fatal("empty workers allowed")
	}
	var workers Workers
	if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error {
		t.Error("invalid payload reached handler")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c = testClient(t, pool, &workers, Config{})
	j, err := c.Enqueue(context.Background(), testArgs{}, EnqueueOptions{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(context.Background(), `UPDATE conveyor_jobs SET args='{"value":"wrong"}'::jsonb WHERE id=$1`, j.ID); err != nil {
		t.Fatal(err)
	}
	_, _ = startClient(t, c)
	waitFor(t, func() bool {
		got, err := c.GetJob(context.Background(), j.ID)
		return err == nil && got.State == StateDiscarded
	})
	var message string
	if err = pool.QueryRow(context.Background(), `SELECT error FROM conveyor_job_errors WHERE job_id=$1`, j.ID).Scan(&message); err != nil || !strings.Contains(message, "decode") {
		t.Fatalf("decode error: %s %v", message, err)
	}
}

func TestPostgresUncooperativeShutdown(t *testing.T) {
 pool := testPool(t)
 var workers Workers
 started := make(chan struct{})
 release := make(chan struct{})
 var releaseOnce sync.Once
 unblock := func() { releaseOnce.Do(func() { close(release) }) }
 if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error {
  close(started)
  <-release // Deliberately ignores cancellation.
  return nil
 }); err != nil { t.Fatal(err) }
 c := testClient(t, pool, &workers, Config{ShutdownTimeout: 30*time.Millisecond})
 j, err := c.Enqueue(context.Background(), testArgs{}, EnqueueOptions{})
 if err != nil { t.Fatal(err) }
 ctx, cancel := context.WithCancel(context.Background())
 done := make(chan error,1)
 go func() { done <- c.Run(ctx) }()
 // Registered last so cleanup drains before closing the database pool.
 t.Cleanup(func() { cancel(); unblock(); waitFor(t,func()bool{return !c.running.Load()}) })
 select { case <-started: case <-time.After(5*time.Second): t.Fatal("worker not started") }
 if err := c.Run(ctx); err == nil { t.Fatal("concurrent Run accepted") }
 cancel()
 select {
 case err := <-done: if !errors.Is(err,context.DeadlineExceeded) { t.Fatalf("timeout: %v",err) }
 case <-time.After(3*time.Second): t.Fatal("shutdown did not time out")
 }
 got, err := c.GetJob(context.Background(),j.ID)
 if err != nil || got.State != StateRunning { t.Fatalf("live handler released early: %+v %v",got,err) }
 if err := c.Run(context.Background()); err == nil { t.Fatal("restart while old handler alive accepted") }
 unblock()
 waitFor(t,func()bool{return !c.running.Load()})
 got,err=c.GetJob(context.Background(),j.ID)
 if err!=nil||got.State!=StateCompleted { t.Fatalf("late result: %+v %v",got,err) }
}

func TestPostgresOutcomeAtomicity(t *testing.T) {
 pool:=testPool(t)
 var workers Workers
 if err:=Register(&workers,func(context.Context,*TypedJob[testArgs])error{return nil});err!=nil{t.Fatal(err)}
 c:=testClient(t,pool,&workers,Config{})
 ctx:=context.Background()
 j,err:=c.Enqueue(ctx,testArgs{},EnqueueOptions{});if err!=nil{t.Fatal(err)}
 j,err=c.claim(ctx,"default");if err!=nil{t.Fatal(err)}
 // Force an error-history insertion failure after the state update. Both
 // mutations must roll back; a retry state without its error is unacceptable.
 if _,err=pool.Exec(ctx,`INSERT INTO conveyor_job_errors(job_id,attempt,error) VALUES ($1,$2,'existing')`,j.ID,j.Attempt);err!=nil{t.Fatal(err)}
 if err=c.finish(ctx,j,errors.New("collision"));err==nil{t.Fatal("expected insertion conflict")}
 got,err:=c.GetJob(ctx,j.ID);if err!=nil||got.State!=StateRunning{t.Fatalf("partial outcome committed: %+v %v",got,err)}
 if err=c.finish(ctx,j,nil);err!=nil{t.Fatal(err)}
 if err=c.finish(ctx,j,nil);err==nil{t.Fatal("stale attempt outcome accepted")}
}
