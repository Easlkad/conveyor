package conveyor

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestCronParsing(t *testing.T) {
	cases := []struct {
		spec       string
		from, want time.Time
	}{
		{"*/15 * * * *", time.Date(2026, 10, 13, 12, 1, 0, 0, time.UTC), time.Date(2026, 10, 13, 12, 15, 0, 0, time.UTC)},
		{"CRON_TZ=Europe/Istanbul 0 9 * * *", time.Date(2026, 10, 13, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 13, 6, 0, 0, 0, time.UTC)},
		{"@every 1s", time.Date(2026, 10, 13, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 13, 0, 0, 1, 0, time.UTC)},
	}
	for _, tc := range cases {
		s, err := parseSchedule(tc.spec)
		if err != nil {
			t.Fatal(err)
		}
		if got := s.Next(tc.from); !got.Equal(tc.want) {
			t.Fatalf("%s: %s != %s", tc.spec, got, tc.want)
		}
	}
	if _, err := parseSchedule("invalid"); err == nil {
		t.Fatal("invalid cron accepted")
	}
}

func TestPostgresPeriodicLeaderAndMissedSlots(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	c := testClient(t, pool, nil, Config{})
	p := PeriodicJob{Name: "collect", Spec: "@every 1h", Args: testArgs{Value: 42}}
	if err := c.UpsertPeriodic(ctx, p); err != nil {
		t.Fatal(err)
	}
	var initial, unchanged time.Time
	if err := pool.QueryRow(ctx, `SELECT next_run_at FROM conveyor_periodic_jobs WHERE name='collect'`).Scan(&initial); err != nil {
		t.Fatal(err)
	}
	if err := c.UpsertPeriodic(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT next_run_at FROM conveyor_periodic_jobs WHERE name='collect'`).Scan(&unchanged); err != nil || !initial.Equal(unchanged) {
		t.Fatalf("upsert moved schedule: %s %s %v", initial, unchanged, err)
	}
	first, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close(ctx)
	secondConfig := pool.Config().ConnConfig.Copy()
	secondConfig.RuntimeParams["search_path"] = "pg_catalog," + secondConfig.RuntimeParams["search_path"]
	second, err := pgx.ConnectConfig(ctx, secondConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close(ctx)
	leader, err := schedulerLock(ctx, first)
	if err != nil || !leader {
		t.Fatalf("first leader: %v %v", leader, err)
	}
	leader, err = schedulerLock(ctx, second)
	if err != nil || leader {
		t.Fatalf("two leaders: %v %v", leader, err)
	}
	// Two past slots, with 30 minutes to spare before the next one: missed
	// slots are not replayed, the schedule fires once and moves past now.
	var due time.Time
	if err = pool.QueryRow(ctx, `SELECT clock_timestamp()-interval '90 minutes'`).Scan(&due); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `UPDATE conveyor_periodic_jobs SET next_run_at=$1 WHERE name='collect'`, due); err != nil {
		t.Fatal(err)
	}
	if err = c.periodicTick(ctx, first); err != nil {
		t.Fatal(err)
	}
	var jobs int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&jobs); err != nil || jobs != 1 {
		t.Fatalf("missed slots jobs=%d err=%v", jobs, err)
	}
	var future bool
	if err = pool.QueryRow(ctx, `SELECT next_run_at > clock_timestamp() FROM conveyor_periodic_jobs WHERE name='collect'`).Scan(&future); err != nil || !future {
		t.Fatalf("cursor not past now: %v %v", future, err)
	}
	if err = c.periodicTick(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&jobs); err != nil || jobs != 1 {
		t.Fatalf("duplicate slots: %d %v", jobs, err)
	}
	// Release is caused by session loss, not a manual lock handoff.
	var terminated bool
	if err = pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, first.PgConn().PID()).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("terminate: %v %v", terminated, err)
	}
	waitFor(t, func() bool { leader, err := schedulerLock(ctx, second); return err == nil && leader })
	if err = c.periodicTick(ctx, first); err == nil {
		t.Fatal("disconnected leader committed")
	}
	// Rewind to an already enqueued slot. Permanent unique keys prevent replay.
	if _, err = pool.Exec(ctx, `UPDATE conveyor_periodic_jobs SET next_run_at=$1`, due); err != nil {
		t.Fatal(err)
	}
	if err = c.periodicTick(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&jobs); err != nil || jobs != 1 {
		t.Fatalf("handoff duplicate: %d %v", jobs, err)
	}
	// Force an enqueue failure and verify that cursor advancement rolls back.
	if _, err = pool.Exec(ctx, `UPDATE conveyor_periodic_jobs SET next_run_at=$1,kind=''`, due); err != nil {
		t.Fatal(err)
	}
	if err = c.periodicTick(ctx, second); err == nil {
		t.Fatal("invalid periodic enqueue succeeded")
	}
	var after time.Time
	if err = pool.QueryRow(ctx, `SELECT next_run_at FROM conveyor_periodic_jobs`).Scan(&after); err != nil || !after.Equal(due) {
		t.Fatalf("cursor advanced on failure: %s %v", after, err)
	}
	if err = c.RemovePeriodic(ctx, "collect"); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&jobs); err != nil || jobs != 1 {
		t.Fatalf("remove deleted jobs: %d %v", jobs, err)
	}
}

// A once-a-minute schedule whose database was down for six weeks queues one
// run, not the ~60,000 it missed, and its next run is in the future.
func TestPostgresPeriodicLongOutage(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	c := testClient(t, pool, nil, Config{})
	if err := c.UpsertPeriodic(ctx, PeriodicJob{Name: "cleanup", Spec: "@every 1m", Args: testArgs{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE conveyor_periodic_jobs SET next_run_at=clock_timestamp()-interval '42 days'`); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for range 3 {
		if err = c.periodicTick(ctx, conn); err != nil {
			t.Fatal(err)
		}
	}
	var jobs int
	var future bool
	if err = pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM conveyor_jobs), (SELECT next_run_at > clock_timestamp() FROM conveyor_periodic_jobs)`).Scan(&jobs, &future); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 || !future {
		t.Fatalf("after outage: jobs=%d next in future=%v", jobs, future)
	}
}

func TestPostgresPeriodicRunWithTwoClients(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	if err := Register(&workers, func(context.Context, *TypedJob[testArgs]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	config := Config{RescueInterval: 10 * time.Millisecond}
	c1 := testClient(t, pool, &workers, config)
	c2 := testClient(t, pool, &workers, config)
	if err := c1.UpsertPeriodic(ctx, PeriodicJob{Name: "tick", Spec: "@every 1s", Args: testArgs{}}); err != nil {
		t.Fatal(err)
	}
	startClient(t, c1)
	startClient(t, c2)
	waitFor(t, func() bool {
		var n int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs WHERE state='completed'`).Scan(&n)
		return err == nil && n >= 2
	})
	var baseline, pid int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&baseline); err != nil {
		t.Fatal(err)
	}
	name := "conveyor-scheduler:" + pool.Config().ConnConfig.RuntimeParams["search_path"]
	if err := pool.QueryRow(ctx, `SELECT a.pid FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
 WHERE a.application_name=$1 AND l.locktype='advisory' AND l.granted`, name).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	var terminated bool
	if err := pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("leader disconnect: %v %v", terminated, err)
	}
	waitFor(t, func() bool {
		var n int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs WHERE state='completed'`).Scan(&n)
		return err == nil && n >= baseline+2
	})
	var duplicate bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT unique_key FROM conveyor_jobs GROUP BY unique_key HAVING count(*)>1)`).Scan(&duplicate); err != nil || duplicate {
		t.Fatalf("duplicate cron slots: %v %v", duplicate, err)
	}
}

func TestPostgresPeriodicValidation(t *testing.T) {
	pool := testPool(t)
	c := testClient(t, pool, nil, Config{})
	for _, p := range []PeriodicJob{{Spec: "* * * * *", Args: testArgs{}}, {Name: "x", Spec: "invalid", Args: testArgs{}}, {Name: "x", Spec: "* * * * *"}, {Name: "x", Spec: "* * * * *", Args: testArgs{}, Options: EnqueueOptions{UniqueKey: "x"}}, {Name: "x", Spec: "* * * * *", Args: testArgs{}, Options: EnqueueOptions{MaxAttempts: -1}}} {
		if err := c.UpsertPeriodic(context.Background(), p); err == nil {
			t.Fatalf("invalid periodic accepted %+v", p)
		}
	}
	if err := c.UpsertPeriodic(context.Background(), PeriodicJob{Name: "never", Spec: "0 0 31 2 *", Args: testArgs{}}); err == nil {
		t.Fatal("impossible date accepted")
	}
}
