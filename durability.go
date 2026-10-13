package conveyor

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrLeaseLost means this attempt is no longer authorized to persist a result.
var ErrLeaseLost = errors.New("conveyor: job lease lost")

// Cancel makes a pending/running job terminal. Running handlers observe context
// cancellation on the next heartbeat. Terminal jobs stay unchanged.
// It cannot undo a side effect already performed by a handler.
func (c *Client) Cancel(ctx context.Context, id int64) (*Job, error) {
	return scanJob(c.pool.QueryRow(ctx, `UPDATE conveyor_jobs SET
 state=CASE WHEN state IN ('completed','discarded','cancelled') THEN state ELSE 'cancelled' END,
 finished_at=CASE WHEN state IN ('completed','discarded','cancelled') THEN finished_at ELSE now() END,
 lease_expires_at=NULL WHERE id=$1 RETURNING `+columns, id))
}

func (c *Client) wakeup() <-chan struct{} {
	c.wakeMu.Lock()
	defer c.wakeMu.Unlock()
	return c.wake
}
func (c *Client) signal() {
	c.wakeMu.Lock()
	defer c.wakeMu.Unlock()
	close(c.wake)
	c.wake = make(chan struct{})
}
func waitWake(ctx context.Context, wake <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-wake:
		return true
	case <-timer.C:
		return true
	}
}

// A dedicated connection avoids consuming a pool slot for LISTEN. Reconnects
// recheck the queue; polling remains active even while this connection is down.
func (c *Client) listen(ctx context.Context) {
	for ctx.Err() == nil {
		connectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		config := c.pool.Config().ConnConfig.Copy()
		config.RuntimeParams["application_name"] = "conveyor-listener:" + config.RuntimeParams["search_path"]
		conn, err := pgx.ConnectConfig(connectCtx, config)
		cancel()
		if err == nil {
			_, err = conn.Exec(ctx, "LISTEN conveyor_jobs_changed")
			if err == nil {
				c.signal()
			}
			for err == nil && ctx.Err() == nil {
				_, err = conn.WaitForNotification(ctx)
				if err == nil {
					c.signal()
				}
			}
			closeCtx, stop := context.WithTimeout(context.Background(), time.Second)
			_ = conn.Close(closeCtx)
			stop()
		}
		if ctx.Err() != nil {
			return
		}
		c.config.Logger.Warn("notification listener reconnecting", "error", err)
		if !pause(ctx, time.Second) {
			return
		}
	}
}

func (c *Client) renew(ctx context.Context, job *Job) error {
	tag, err := c.pool.Exec(ctx, `UPDATE conveyor_jobs SET
 lease_expires_at=clock_timestamp()+($3::bigint * interval '1 microsecond')
 WHERE id=$1 AND attempt=$2 AND state='running' AND lease_expires_at > clock_timestamp()`, job.ID, job.Attempt, c.config.LeaseDuration.Microseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}
	return nil
}

func (c *Client) perform(ctx context.Context, job *Job) error {
	handlerCtx, cancelHandler := context.WithCancel(ctx)
	defer cancelHandler()
	heartbeatCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(c.config.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				done <- nil
				return
			case <-ticker.C:
			}
			queryCtx, cancel := context.WithTimeout(heartbeatCtx, c.config.HeartbeatInterval)
			err := c.renew(queryCtx, job)
			cancel()
			if heartbeatCtx.Err() != nil {
				done <- nil
				return
			}
			if err != nil {
				// Conservatively stop on DB uncertainty. The rescuer will recover the
				// durable attempt after expiry; never renew an already expired lease.
				c.config.Logger.Warn("job heartbeat lost", "id", job.ID, "attempt", job.Attempt, "error", err)
				cancelHandler()
				done <- ErrLeaseLost
				return
			}
		}
	}()
	err := c.loadInputs(handlerCtx, job)
	if err == nil {
		err = execute(handlerCtx, c.handlers[job.Kind], job)
	}
	stop()
	if heartbeatErr := <-done; heartbeatErr != nil {
		return heartbeatErr
	}
	return err
}

func (c *Client) maintain(ctx context.Context) {
	for ctx.Err() == nil {
		queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := c.rescue(queryCtx)
		if err == nil {
			err = c.promote(queryCtx)
		}
		if err == nil {
			err = c.advanceWorkflows(queryCtx)
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			c.config.Logger.Warn("queue maintenance failed", "error", err)
		}
		if !pause(ctx, c.config.RescueInterval) {
			return
		}
	}
}

func (c *Client) promote(ctx context.Context) error {
	_, err := c.pool.Exec(ctx, `WITH due AS (
 SELECT id FROM conveyor_jobs WHERE state='scheduled' AND run_at<=now()
 ORDER BY run_at,id FOR UPDATE SKIP LOCKED LIMIT 1000
 ) UPDATE conveyor_jobs j SET state='available' FROM due WHERE j.id=due.id`)
	return err
}

func (c *Client) rescue(ctx context.Context) error {
	// State and error-history writes share one statement/transaction. Row locks
	// serialize with heartbeat, finish and cancellation across all instances.
	_, err := c.pool.Exec(ctx, `WITH expired AS (
 SELECT id FROM conveyor_jobs WHERE state='running' AND lease_expires_at<=clock_timestamp()
 ORDER BY lease_expires_at,id FOR UPDATE SKIP LOCKED LIMIT 100
 ), rescued AS (
 UPDATE conveyor_jobs j SET state=CASE WHEN attempt>=max_attempts THEN 'discarded' ELSE 'retryable' END,
 run_at=now(), finished_at=CASE WHEN attempt>=max_attempts THEN now() ELSE NULL END, lease_expires_at=NULL
 FROM expired WHERE j.id=expired.id RETURNING j.id,j.attempt
 ) INSERT INTO conveyor_job_errors(job_id,attempt,error)
 SELECT id,attempt,'worker lease expired' FROM rescued`)
	return err
}
