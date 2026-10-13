package conveyor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestPostgresUniqueConcurrentAndTransactional(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	c := testClient(t, pool, nil, Config{})
	const n = 20
	ids := make(chan int64, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			j, err := c.Enqueue(ctx, testArgs{Value: i}, EnqueueOptions{UniqueKey: "order-42"})
			if err != nil {
				t.Error(err)
				return
			}
			ids <- j.ID
		}(i)
	}
	wg.Wait()
	close(ids)
	var first int64
	for id := range ids {
		if first == 0 {
			first = id
		}
		if id != first {
			t.Fatalf("unique IDs %d / %d", first, id)
		}
	}
	if first == 0 {
		t.Fatal("no jobs")
	}
	// A completed job retains its key and original arguments/options.
	if _, err := pool.Exec(ctx, `UPDATE conveyor_jobs SET state='completed' WHERE id=$1`, first); err != nil {
		t.Fatal(err)
	}
	j, err := c.Enqueue(ctx, testArgs{Value: 99}, EnqueueOptions{UniqueKey: "order-42", MaxAttempts: 1})
	if err != nil || j.ID != first || j.MaxAttempts != 25 || j.State != StateCompleted {
		t.Fatalf("terminal unique: %+v %v", j, err)
	}
	other, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{Queue: "other", UniqueKey: "order-42"})
	if err != nil || other.ID == first {
		t.Fatalf("queue scope: %+v %v", other, err)
	}
	for i := 0; i < 2; i++ {
		if _, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = c.EnqueueTx(ctx, tx, testArgs{}, EnqueueOptions{UniqueKey: "rollback"}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs WHERE unique_key='rollback'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("rollback: %d %v", count, err)
	}
}

func TestPostgresLeaseRescueAndFencing(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{})
	if _, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{MaxAttempts: 2}); err != nil {
		t.Fatal(err)
	}
	old, err := c.claim(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	expire := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE conveyor_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, old.ID); err != nil {
			t.Fatal(err)
		}
	}
	expire()
	if err = c.renew(ctx, old); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("revived expired lease: %v", err)
	}
	if err = c.finish(ctx, old, nil); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expired finish: %v", err)
	}
	// Multiple rescuers racing must record exactly one error for the attempt.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.rescue(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	fresh, err := c.claim(ctx, "default")
	if err != nil || fresh.Attempt != 2 {
		t.Fatalf("reclaim: %+v %v", fresh, err)
	}
	if err = c.renew(ctx, old); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale heartbeat: %v", err)
	}
	if err = c.finish(ctx, old, nil); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale finish: %v", err)
	}
	expire()
	if err = c.rescue(ctx); err != nil {
		t.Fatal(err)
	}
	j, err := c.GetJob(ctx, old.ID)
	if err != nil || j.State != StateDiscarded || j.FinishedAt == nil || j.LeaseExpiresAt != nil {
		t.Fatalf("limit: %+v %v", j, err)
	}
	var count int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_job_errors WHERE job_id=$1`, j.ID).Scan(&count); err != nil || count != 2 {
		t.Fatalf("errors: %d %v", count, err)
	}
}

func TestPostgresHeartbeatAndRemoteCancellation(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	started := make(chan struct{})
	cancelled := make(chan struct{})
	var calls atomic.Int32
	if err := Register(&workers, func(ctx context.Context, j *TypedJob[testArgs]) error {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	config := Config{LeaseDuration: 300 * time.Millisecond, HeartbeatInterval: 50 * time.Millisecond, RescueInterval: 20 * time.Millisecond}
	worker := testClient(t, pool, &workers, config)
	remote := testClient(t, pool, nil, Config{})
	job, err := remote.Enqueue(ctx, testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	startClient(t, worker)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("not started")
	}
	var initial time.Time
	j, err := remote.GetJob(ctx, job.ID)
	if err != nil || j.LeaseExpiresAt == nil {
		t.Fatalf("lease: %+v %v", j, err)
	}
	initial = *j.LeaseExpiresAt
	// Observe renewal beyond a full original lease; rescuers must leave it alone.
	waitFor(t, func() bool {
		j, err := remote.GetJob(ctx, job.ID)
		return err == nil && j.LeaseExpiresAt != nil && j.LeaseExpiresAt.After(initial.Add(config.LeaseDuration))
	})
	j, err = remote.Cancel(ctx, job.ID)
	if err != nil || j.State != StateCancelled {
		t.Fatalf("cancel: %+v %v", j, err)
	}
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("remote context cancellation missing")
	}
	j, err = remote.GetJob(ctx, job.ID)
	if err != nil || j.State != StateCancelled || calls.Load() != 1 {
		t.Fatalf("cancel result overwritten: %+v %v calls=%d", j, err, calls.Load())
	}
}

func TestPostgresScheduledAndPendingCancellation(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{RescueInterval: 10 * time.Millisecond})
	scheduled, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{RunAt: time.Now().Add(time.Hour)})
	if err != nil || scheduled.State != StateScheduled {
		t.Fatalf("scheduled: %+v %v", scheduled, err)
	}
	if err = c.promote(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = c.claim(ctx, "default"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("early claim: %v", err)
	}
	if _, err = pool.Exec(ctx, `UPDATE conveyor_jobs SET run_at=now() WHERE id=$1`, scheduled.ID); err != nil {
		t.Fatal(err)
	}
	startClient(t, c)
	waitFor(t, func() bool { j, err := c.GetJob(ctx, scheduled.ID); return err == nil && j.State == StateCompleted })
	j, err := c.Cancel(ctx, scheduled.ID)
	if err != nil || j.State != StateCompleted {
		t.Fatalf("terminal cancel: %+v %v", j, err)
	}
	pending, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{RunAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Cancel(ctx, pending.ID); err != nil {
		t.Fatal(err)
	}
	j, err = c.GetJob(ctx, pending.ID)
	if err != nil || j.State != StateCancelled || j.Attempt != 0 {
		t.Fatalf("pending cancel: %+v %v", j, err)
	}
	if _, err = c.Cancel(ctx, -1); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing cancel: %v", err)
	}
}

func TestPostgresNotifyCommitRollbackAndWakeup(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	listener, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close(ctx)
	if _, err = listener.Exec(ctx, "LISTEN conveyor_jobs_changed"); err != nil {
		t.Fatal(err)
	}
	producer := testClient(t, pool, nil, Config{})
	for _, commit := range []bool{false, true} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = producer.EnqueueTx(ctx, tx, testArgs{}, EnqueueOptions{}); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		readCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		_, err = listener.WaitForNotification(readCtx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			_ = tx.Rollback(ctx)
			t.Fatalf("precommit notify: %v", err)
		}
		if commit {
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		readCtx, cancel = context.WithTimeout(ctx, 100*time.Millisecond)
		_, err = listener.WaitForNotification(readCtx)
		cancel()
		if commit && err != nil {
			t.Fatalf("commit notification: %v", err)
		}
		if !commit && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("rollback notification: %v", err)
		}
	}
	var workers Workers
	if err = Register(&workers, func(context.Context, *TypedJob[testArgs]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{PollInterval: time.Hour})
	startClient(t, c)
	waitFor(t, func() bool {
		var n int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs WHERE state='completed'`).Scan(&n)
		return err == nil && n == 1
	})
	// Dedicated listener must have completed LISTEN before sending the new job.
	waitFor(t, func() bool {
		var n int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE query='LISTEN conveyor_jobs_changed' AND pid<>$1`, listener.PgConn().PID()).Scan(&n)
		return err == nil && n > 0
	})
	j, err := producer.Enqueue(ctx, testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { j, err := producer.GetJob(ctx, j.ID); return err == nil && j.State == StateCompleted })
}

func TestPostgresLeaseConfiguration(t *testing.T) {
	pool := testPool(t)
	for _, cfg := range []Config{{LeaseDuration: -1}, {LeaseDuration: time.Second, HeartbeatInterval: time.Second}, {RescueInterval: -1}} {
		if _, err := NewClient(pool, nil, cfg); err == nil {
			t.Fatalf("invalid lease accepted: %+v", cfg)
		}
	}
}

func TestPostgresListenerDisconnectPollingAndReconnect(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	processed := make(chan int64, 2)
	if err := Register(&workers, func(_ context.Context, j *TypedJob[testArgs]) error { processed <- j.ID; return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{PollInterval: 20 * time.Millisecond})
	startClient(t, c)
	name := "conveyor-listener:" + pool.Config().ConnConfig.RuntimeParams["search_path"]
	var first int
	waitFor(t, func() bool {
		return pool.QueryRow(ctx, `SELECT pid FROM pg_stat_activity WHERE application_name=$1`, name).Scan(&first) == nil
	})
	var terminated bool
	if err := pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, first).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("terminate listener: %v %v", terminated, err)
	}
	j, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Reconnect waits one second. A job processed before that proves polling
	// remains useful while the LISTEN connection is absent.
	select {
	case id := <-processed:
		if id != j.ID {
			t.Fatalf("unexpected ID %d", id)
		}
	case <-time.After(800 * time.Millisecond):
		t.Fatal("polling fallback failed")
	}
	waitFor(t, func() bool {
		var pid int
		return pool.QueryRow(ctx, `SELECT pid FROM pg_stat_activity WHERE application_name=$1 AND query='LISTEN conveyor_jobs_changed'`, name).Scan(&pid) == nil && pid != first
	})
}

func TestPostgresLeaseLossCancelsHandlerAndRecovers(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	started := make(chan struct{})
	lost := make(chan struct{})
	if err := Register(&workers, func(ctx context.Context, j *TypedJob[testArgs]) error {
		if j.Attempt == 1 {
			close(started)
			<-ctx.Done()
			close(lost)
			return nil
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{HeartbeatInterval: 30 * time.Millisecond, RescueInterval: 10 * time.Millisecond})
	j, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	startClient(t, c)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not started")
	}
	if _, err = pool.Exec(ctx, `UPDATE conveyor_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, j.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lost:
	case <-time.After(2 * time.Second):
		t.Fatal("lease loss did not cancel context")
	}
	waitFor(t, func() bool {
		j, err := c.GetJob(ctx, j.ID)
		return err == nil && j.State == StateCompleted && j.Attempt == 2
	})
}

func TestPostgresExpiredUncooperativeHandlerCannotOverwrite(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	if err := Register(&workers, func(_ context.Context, j *TypedJob[testArgs]) error {
		if j.Attempt == 1 {
			close(started)
			<-release
			return errors.New("stale handler result")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	config := Config{HeartbeatInterval: 20 * time.Millisecond, RescueInterval: 10 * time.Millisecond}
	c1 := testClient(t, pool, &workers, config)
	c2 := testClient(t, pool, &workers, config)
	j, err := c1.Enqueue(ctx, testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cancel1, done1 := startClient(t, c1)
	t.Cleanup(unblock)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not started")
	}
	cancel1() // Stop fetching/maintenance while leaving the handler blocked.
	if _, err = pool.Exec(ctx, `UPDATE conveyor_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, j.ID); err != nil {
		t.Fatal(err)
	}
	startClient(t, c2)
	waitFor(t, func() bool {
		j, err := c2.GetJob(ctx, j.ID)
		return err == nil && j.State == StateCompleted && j.Attempt == 2
	})
	unblock()
	select {
	case err := <-done1:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("old worker did not drain")
	}
	final, err := c2.GetJob(ctx, j.ID)
	if err != nil || final.State != StateCompleted || final.Attempt != 2 {
		t.Fatalf("stale result overwrote new result: %+v %v", final, err)
	}
}
