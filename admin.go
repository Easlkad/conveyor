package conveyor

import (
	"context"
	"errors"
	"time"
)

// ErrInvalidTransition means the requested action is unsafe for this job.
var ErrInvalidTransition = errors.New("conveyor: invalid job transition")

type QueueStat struct {
	Queue string
	State State
	Count int64
}
type JobFilter struct {
	Queue    string
	State    State
	BeforeID int64
	Limit    int
}
type JobError struct {
	Attempt    int
	Error      string
	OccurredAt time.Time
}

func validState(s State) bool {
	switch s {
	case StateScheduled, StateAvailable, StateRunning, StateRetryable, StateCompleted, StateCancelled, StateDiscarded:
		return true
	}
	return false
}

// Stats returns durable counts across all clients sharing this schema.
func (c *Client) Stats(ctx context.Context) ([]QueueStat, error) {
	rows, err := c.pool.Query(ctx, `SELECT queue,state,count(*) FROM conveyor_jobs GROUP BY queue,state ORDER BY queue,state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	stats := make([]QueueStat, 0)
	for rows.Next() {
		var s QueueStat
		if err = rows.Scan(&s.Queue, &s.State, &s.Count); err != nil {
			return nil, err
		}
		stats = append(stats, s)
	}
	return stats, rows.Err()
}

// ListJobs uses descending ID cursor pagination, with at most 100 jobs per page.
func (c *Client) ListJobs(ctx context.Context, f JobFilter) ([]Job, error) {
	if f.Limit == 0 {
		f.Limit = 50
	}
	if f.Limit < 1 || f.Limit > 100 || f.BeforeID < 0 || (f.State != "" && !validState(f.State)) {
		return nil, errors.New("conveyor: invalid job filter")
	}
	rows, err := c.pool.Query(ctx, `SELECT `+columns+` FROM conveyor_jobs WHERE ($1='' OR queue=$1) AND ($2='' OR state=$2) AND ($3::bigint=0 OR id<$3) ORDER BY id DESC LIMIT $4`, f.Queue, string(f.State), f.BeforeID, f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]Job, 0)
	for rows.Next() {
		j, e := scanJob(rows)
		if e != nil {
			return nil, e
		}
		jobs = append(jobs, *j)
	}
	return jobs, rows.Err()
}

func (c *Client) JobErrors(ctx context.Context, id int64) ([]JobError, error) {
	rows, err := c.pool.Query(ctx, `SELECT attempt,error,occurred_at FROM conveyor_job_errors WHERE job_id=$1 ORDER BY attempt`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]JobError, 0)
	for rows.Next() {
		var e JobError
		if err = rows.Scan(&e.Attempt, &e.Error, &e.OccurredAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Retry releases a failed/cancelled standalone job immediately. Attempts and
// errors are preserved; an exhausted job receives one additional attempt.
// Workflow jobs cannot be reopened after orchestration has consumed their result.
func (c *Client) Retry(ctx context.Context, id int64) (*Job, error) {
	return c.adminTransition(ctx, id, true)
}

// Discard terminates pending/running jobs. A running handler observes lease loss
// on its next heartbeat, just as with Cancel. Workflow reconciliation handles it.
func (c *Client) Discard(ctx context.Context, id int64) (*Job, error) {
	return c.adminTransition(ctx, id, false)
}

func (c *Client) adminTransition(ctx context.Context, id int64, retry bool) (*Job, error) {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	j, err := scanJob(tx.QueryRow(ctx, `SELECT `+columns+` FROM conveyor_jobs WHERE id=$1 FOR UPDATE`, id))
	if err != nil {
		return nil, err
	}
	if retry {
		if j.WorkflowID != nil || (j.State != StateRetryable && j.State != StateDiscarded && j.State != StateCancelled) {
			return nil, ErrInvalidTransition
		}
		j, err = scanJob(tx.QueryRow(ctx, `UPDATE conveyor_jobs SET state='available',run_at=now(),finished_at=NULL,lease_expires_at=NULL,output=NULL,max_attempts=GREATEST(max_attempts,attempt+1) WHERE id=$1 RETURNING `+columns, id))
	} else {
		if j.State == StateCompleted || j.State == StateCancelled || j.State == StateDiscarded {
			return nil, ErrInvalidTransition
		}
		j, err = scanJob(tx.QueryRow(ctx, `UPDATE conveyor_jobs SET state='discarded',finished_at=now(),lease_expires_at=NULL WHERE id=$1 RETURNING `+columns, id))
	}
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return j, nil
}
