package conveyor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/robfig/cron/v3"
)

// PeriodicJob is a persisted schedule. All worker instances see the same rows.
// Standard five-field cron and descriptors such as @every 1m are supported.
type PeriodicJob struct {
	Name    string
	Spec    string
	Args    Args
	Options EnqueueOptions
}

func parseSchedule(spec string) (cron.Schedule, error) {
	if !strings.HasPrefix(spec, "CRON_TZ=") && !strings.HasPrefix(spec, "TZ=") {
		spec = "CRON_TZ=UTC " + spec
	}
	return cron.ParseStandard(spec)
}

// UpsertPeriodic creates or updates a durable schedule. Reapplying an unchanged
// expression keeps its next occurrence; changing it starts from the DB clock.
// Future occurrences use the latest arguments/options. Existing jobs keep theirs.
func (c *Client) UpsertPeriodic(ctx context.Context, p PeriodicJob) error {
	if p.Name == "" {
		return errors.New("conveyor: periodic name is required")
	}
	if !p.Options.RunAt.IsZero() || p.Options.UniqueKey != "" {
		return errors.New("conveyor: periodic jobs own RunAt and UniqueKey")
	}
	schedule, err := parseSchedule(p.Spec)
	if err != nil {
		return fmt.Errorf("conveyor: cron expression: %w", err)
	}
	kind, err := argsKind(p.Args)
	if err != nil {
		return err
	}
	payload, err := marshalArgs(p.Args)
	if err != nil {
		return err
	}
	queue := p.Options.Queue
	if queue == "" {
		queue = "default"
	}
	attempts := p.Options.MaxAttempts
	if attempts == 0 {
		attempts = 25
	}
	if attempts < 1 {
		return errors.New("conveyor: max attempts must be positive")
	}
	var now time.Time
	if err = c.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return err
	}
	next := schedule.Next(now.UTC())
	if next.IsZero() {
		return errors.New("conveyor: cron has no future occurrence")
	}
	_, err = c.pool.Exec(ctx, `INSERT INTO conveyor_periodic_jobs(name,spec,kind,args,queue,priority,max_attempts,next_run_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(name) DO UPDATE SET
 next_run_at=CASE WHEN conveyor_periodic_jobs.spec=EXCLUDED.spec THEN conveyor_periodic_jobs.next_run_at ELSE EXCLUDED.next_run_at END,
 spec=EXCLUDED.spec,kind=EXCLUDED.kind,args=EXCLUDED.args,queue=EXCLUDED.queue,priority=EXCLUDED.priority,max_attempts=EXCLUDED.max_attempts`, p.Name, p.Spec, kind, payload, queue, p.Options.Priority, attempts, next)
	return err
}

// RemovePeriodic stops future occurrences; already enqueued jobs are preserved.
func (c *Client) RemovePeriodic(ctx context.Context, name string) error {
	_, err := c.pool.Exec(ctx, `DELETE FROM conveyor_periodic_jobs WHERE name=$1`, name)
	return err
}

type persistedArgs struct {
	kind    string
	payload json.RawMessage
}

func (a persistedArgs) Kind() string                 { return a.kind }
func (a persistedArgs) MarshalJSON() ([]byte, error) { return a.payload, nil }

// Leadership is session-scoped, per periodic table. Scheduling transactions use this
// same connection, so a disconnected leader cannot commit without the lock.
func schedulerLock(ctx context.Context, conn *pgx.Conn) (bool, error) {
	var leader bool
	// Use the resolved table OID, so different search_path prefixes pointing at
	// the same queue still elect one leader. OIDs are unique within a database.
	err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock((726394::bigint << 32) | 'conveyor_periodic_jobs'::regclass::oid::bigint)`).Scan(&leader)
	return leader, err
}

func (c *Client) schedule(ctx context.Context) {
	for ctx.Err() == nil {
		connectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		config := c.pool.Config().ConnConfig.Copy()
		config.RuntimeParams["application_name"] = "conveyor-scheduler:" + config.RuntimeParams["search_path"]
		conn, err := pgx.ConnectConfig(connectCtx, config)
		cancel()
		leader := false
		for err == nil && ctx.Err() == nil {
			tickCtx, stop := context.WithTimeout(ctx, 10*time.Second)
			if !leader {
				leader, err = schedulerLock(tickCtx, conn)
			}
			if err == nil && leader {
				err = c.periodicTick(tickCtx, conn)
			}
			stop()
			if err != nil || !pause(ctx, time.Second) {
				break
			}
		}
		if conn != nil {
			closeCtx, stop := context.WithTimeout(context.Background(), time.Second)
			_ = conn.Close(closeCtx)
			stop()
		}
		if ctx.Err() != nil {
			return
		}
		c.config.Logger.Warn("periodic scheduler reconnecting", "error", err)
		if !pause(ctx, time.Second) {
			return
		}
	}
}

func (c *Client) periodicTick(ctx context.Context, conn *pgx.Conn) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	var now time.Time
	if err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return err
	}
	type due struct {
		name, spec, kind, queue string
		payload                 json.RawMessage
		priority, attempts      int
		next                    time.Time
	}
	rows, err := tx.Query(ctx, `SELECT name,spec,kind,args,queue,priority,max_attempts,next_run_at FROM conveyor_periodic_jobs
 WHERE next_run_at<=$1 ORDER BY next_run_at,name FOR UPDATE SKIP LOCKED LIMIT 32`, now)
	if err != nil {
		return err
	}
	var pending []due
	for rows.Next() {
		var p due
		if err = rows.Scan(&p.name, &p.spec, &p.kind, &p.payload, &p.queue, &p.priority, &p.attempts, &p.next); err != nil {
			rows.Close()
			return err
		}
		pending = append(pending, p)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, p := range pending {
		schedule, err := parseSchedule(p.spec)
		if err != nil {
			return err
		}
		// One run for the due slot, however many were missed: after an outage
		// the schedule fires once and continues from now instead of replaying
		// every missed occurrence (a day down would be 1440 runs of a
		// once-a-minute job, queued ahead of real work). The key names the
		// oldest due slot, so a rewound cursor cannot enqueue it twice.
		key := fmt.Sprintf("conveyor:periodic:%s:%s", p.name, p.next.UTC().Format(time.RFC3339Nano))
		if _, err = enqueue(ctx, tx, persistedArgs{p.kind, p.payload}, EnqueueOptions{Queue: p.queue, Priority: p.priority, MaxAttempts: p.attempts, UniqueKey: key}); err != nil {
			return err
		}
		next := schedule.Next(now.UTC())
		if next.IsZero() || !next.After(p.next) || !next.After(now) {
			return errors.New("conveyor: cron stopped advancing")
		}
		p.next = next
		if _, err = tx.Exec(ctx, `UPDATE conveyor_periodic_jobs SET next_run_at=$2 WHERE name=$1`, p.name, p.next); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
