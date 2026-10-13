package conveyor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type WorkflowState string

const (
	WorkflowRunning            WorkflowState = "running"
	WorkflowCompleted          WorkflowState = "completed"
	WorkflowCompensating       WorkflowState = "compensating"
	WorkflowCompensated        WorkflowState = "compensated"
	WorkflowCompensationFailed WorkflowState = "compensation_failed"
)

// WorkflowStep defines a DAG node. Args/Compensation identify registered jobs.
// Compensation is optional and runs only for a successfully completed step.
type WorkflowStep struct {
	Name         string
	Args         Args
	DependsOn    []string
	Options      EnqueueOptions
	Compensation Args
}

// Sequence returns a copy with each step depending on the preceding step.
func Sequence(steps ...WorkflowStep) []WorkflowStep {
	result := append([]WorkflowStep(nil), steps...)
	for i := range result {
		result[i].DependsOn = []string{}
		if i > 0 {
			result[i].DependsOn = []string{result[i-1].Name}
		}
	}
	return result
}

type Workflow struct {
	ID         int64
	Name       string
	State      WorkflowState
	Error      *string
	CreatedAt  time.Time
	FinishedAt *time.Time
	Steps      []WorkflowStepRun
}

// WorkflowStepRun is a snapshot. A nil Job means dependencies are still pending,
// or the forward path was stopped before this node was enqueued.
type WorkflowStepRun struct {
	Name         string
	DependsOn    []string
	Job          *Job
	Compensation *Job
}

type storedStep struct {
	name, kind, queue            string
	position, priority, attempts int
	deps                         []string
	args                         json.RawMessage
	compensationKind             *string
	compensationArgs             json.RawMessage
	jobID, compensationID        *int64
	jobState, compensationState  *string
}

func prepareWorkflow(name string, steps []WorkflowStep) ([]storedStep, error) {
	if name == "" || len(steps) == 0 || len(steps) > 1000 {
		return nil, errors.New("conveyor: workflow requires a name and 1..1000 steps")
	}
	names := make(map[string]int, len(steps))
	prepared := make([]storedStep, len(steps))
	for i, s := range steps {
		if s.Name == "" {
			return nil, errors.New("conveyor: step name is required")
		}
		if _, exists := names[s.Name]; exists {
			return nil, fmt.Errorf("conveyor: duplicate step %q", s.Name)
		}
		names[s.Name] = i
		if !s.Options.RunAt.IsZero() || s.Options.UniqueKey != "" {
			return nil, errors.New("conveyor: workflow steps own RunAt and UniqueKey")
		}
		kind, err := argsKind(s.Args)
		if err != nil {
			return nil, err
		}
		payload, err := marshalArgs(s.Args)
		if err != nil {
			return nil, err
		}
		p := storedStep{name: s.Name, kind: kind, args: payload, queue: s.Options.Queue, priority: s.Options.Priority, attempts: s.Options.MaxAttempts, deps: append([]string{}, s.DependsOn...)}
		if p.queue == "" {
			p.queue = "default"
		}
		if p.attempts == 0 {
			p.attempts = 25
		}
		if p.attempts < 1 {
			return nil, errors.New("conveyor: max attempts must be positive")
		}
		if s.Compensation != nil {
			kind, err := argsKind(s.Compensation)
			if err != nil {
				return nil, err
			}
			p.compensationKind = &kind
			p.compensationArgs, err = marshalArgs(s.Compensation)
			if err != nil {
				return nil, err
			}
		}
		prepared[i] = p
	}
	// Stable topological order also defines reverse dependency order for saga.
	colors := make([]int, len(steps))
	var ordered []storedStep
	var visit func(int) error
	visit = func(i int) error {
		if colors[i] == 1 {
			return fmt.Errorf("conveyor: workflow cycle at %q", steps[i].Name)
		}
		if colors[i] == 2 {
			return nil
		}
		colors[i] = 1
		seen := map[string]bool{}
		for _, dependency := range steps[i].DependsOn {
			index, exists := names[dependency]
			if !exists {
				return fmt.Errorf("conveyor: unknown dependency %q", dependency)
			}
			if seen[dependency] {
				return fmt.Errorf("conveyor: duplicate dependency %q", dependency)
			}
			seen[dependency] = true
			if err := visit(index); err != nil {
				return err
			}
		}
		colors[i] = 2
		p := prepared[i]
		p.position = len(ordered)
		ordered = append(ordered, p)
		return nil
	}
	for i := range steps {
		if err := visit(i); err != nil {
			return nil, err
		}
	}
	return ordered, nil
}

// StartWorkflow persists all steps and enqueues roots in a single transaction.
// It does not require local worker registrations; producers may run separately.
func (c *Client) StartWorkflow(ctx context.Context, name string, steps []WorkflowStep) (*Workflow, error) {
	prepared, err := prepareWorkflow(name, steps)
	if err != nil {
		return nil, err
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	w, err := startWorkflow(ctx, tx, name, prepared)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

// StartWorkflowTx participates in the caller's transaction without closing it.
func (c *Client) StartWorkflowTx(ctx context.Context, tx pgx.Tx, name string, steps []WorkflowStep) (*Workflow, error) {
	if tx == nil {
		return nil, errors.New("conveyor: transaction is required")
	}
	prepared, err := prepareWorkflow(name, steps)
	if err != nil {
		return nil, err
	}
	return startWorkflow(ctx, tx, name, prepared)
}

const workflowColumns = `id,name,state,error,created_at,finished_at`

func scanWorkflow(row pgx.Row) (*Workflow, error) {
	w := new(Workflow)
	err := row.Scan(&w.ID, &w.Name, &w.State, &w.Error, &w.CreatedAt, &w.FinishedAt)
	return w, err
}

func startWorkflow(ctx context.Context, tx pgx.Tx, name string, steps []storedStep) (*Workflow, error) {
	w, err := scanWorkflow(tx.QueryRow(ctx, `INSERT INTO conveyor_workflows(name) VALUES($1) RETURNING `+workflowColumns, name))
	if err != nil {
		return nil, err
	}
	for _, s := range steps {
		_, err = tx.Exec(ctx, `INSERT INTO conveyor_workflow_steps(workflow_id,name,position,depends_on,kind,args,queue,priority,max_attempts,compensation_kind,compensation_args)
  VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, w.ID, s.name, s.position, s.deps, s.kind, s.args, s.queue, s.priority, s.attempts, s.compensationKind, s.compensationArgs)
		if err != nil {
			return nil, err
		}
	}
	for i := range steps {
		if len(steps[i].deps) == 0 {
			if err = createStepJob(ctx, tx, w.ID, &steps[i], false); err != nil {
				return nil, err
			}
		}
	}
	return w, nil
}

func createStepJob(ctx context.Context, tx pgx.Tx, id int64, s *storedStep, compensation bool) error {
	kind, payload := s.kind, s.args
	if compensation {
		kind, payload = *s.compensationKind, s.compensationArgs
	}
	job, err := enqueue(ctx, tx, persistedArgs{kind, payload}, EnqueueOptions{Queue: s.queue, Priority: s.priority, MaxAttempts: s.attempts})
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE conveyor_jobs SET workflow_id=$2,step_name=$3,compensation=$4 WHERE id=$1`, job.ID, id, s.name, compensation); err != nil {
		return err
	}
	column := "job_id"
	if compensation {
		column = "compensation_job_id"
	}
	if _, err = tx.Exec(ctx, `UPDATE conveyor_workflow_steps SET `+column+`=$3 WHERE workflow_id=$1 AND name=$2`, id, s.name, job.ID); err != nil {
		return err
	}
	state := string(StateAvailable)
	if compensation {
		s.compensationID = &job.ID
		s.compensationState = &state
	} else {
		s.jobID = &job.ID
		s.jobState = &state
	}
	return nil
}

func loadSteps(ctx context.Context, tx pgx.Tx, id int64) ([]storedStep, error) {
	rows, err := tx.Query(ctx, `SELECT s.name,s.position,s.depends_on,s.kind,s.args,s.queue,s.priority,s.max_attempts,
 s.compensation_kind,s.compensation_args,s.job_id,s.compensation_job_id,j.state,c.state
 FROM conveyor_workflow_steps s LEFT JOIN conveyor_jobs j ON j.id=s.job_id
 LEFT JOIN conveyor_jobs c ON c.id=s.compensation_job_id WHERE s.workflow_id=$1 ORDER BY s.position`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var steps []storedStep
	for rows.Next() {
		var s storedStep
		if err = rows.Scan(&s.name, &s.position, &s.deps, &s.kind, &s.args, &s.queue, &s.priority, &s.attempts, &s.compensationKind, &s.compensationArgs, &s.jobID, &s.compensationID, &s.jobState, &s.compensationState); err != nil {
			return nil, err
		}
		steps = append(steps, s)
	}
	return steps, rows.Err()
}

// GetWorkflow returns a consistent snapshot of the graph and both job paths.
func (c *Client) GetWorkflow(ctx context.Context, id int64) (*Workflow, error) {
	tx, err := c.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	w, err := scanWorkflow(tx.QueryRow(ctx, `SELECT `+workflowColumns+` FROM conveyor_workflows WHERE id=$1`, id))
	if err != nil {
		return nil, err
	}
	steps, err := loadSteps(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	for _, s := range steps {
		run := WorkflowStepRun{Name: s.name, DependsOn: s.deps}
		if s.jobID != nil {
			run.Job, err = scanJob(tx.QueryRow(ctx, `SELECT `+columns+` FROM conveyor_jobs WHERE id=$1`, *s.jobID))
			if err != nil {
				return nil, err
			}
		}
		if s.compensationID != nil {
			run.Compensation, err = scanJob(tx.QueryRow(ctx, `SELECT `+columns+` FROM conveyor_jobs WHERE id=$1`, *s.compensationID))
			if err != nil {
				return nil, err
			}
		}
		w.Steps = append(w.Steps, run)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

func (c *Client) loadInputs(ctx context.Context, j *Job) error {
	if j.WorkflowID == nil {
		return nil
	}
	rows, err := c.pool.Query(ctx, `SELECT dependency.name,COALESCE(source.output,'null'::jsonb)
 FROM conveyor_workflow_steps current_step
 JOIN conveyor_workflow_steps dependency ON dependency.workflow_id=current_step.workflow_id
 AND (dependency.name=ANY(current_step.depends_on) OR ($3 AND dependency.name=current_step.name))
 JOIN conveyor_jobs source ON source.id=dependency.job_id AND source.state='completed'
 WHERE current_step.workflow_id=$1 AND current_step.name=$2`, *j.WorkflowID, *j.StepName, j.Compensation)
	if err != nil {
		return err
	}
	defer rows.Close()
	j.Inputs = make(map[string]json.RawMessage)
	for rows.Next() {
		var name string
		var output json.RawMessage
		if err = rows.Scan(&name, &output); err != nil {
			return err
		}
		j.Inputs[name] = output
	}
	return rows.Err()
}

func (c *Client) advanceWorkflows(ctx context.Context) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	rows, err := tx.Query(ctx, `SELECT `+workflowColumns+` FROM conveyor_workflows WHERE state IN ('running','compensating')
 ORDER BY last_checked_at,id FOR UPDATE SKIP LOCKED LIMIT 32`)
	if err != nil {
		return err
	}
	var workflows []*Workflow
	for rows.Next() {
		w, err := scanWorkflow(rows)
		if err != nil {
			rows.Close()
			return err
		}
		workflows = append(workflows, w)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, w := range workflows {
		if err = advanceWorkflow(ctx, tx, w); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE conveyor_workflows SET last_checked_at=clock_timestamp() WHERE id=$1`, w.ID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func setWorkflowState(ctx context.Context, tx pgx.Tx, w *Workflow, state WorkflowState) error {
	_, err := tx.Exec(ctx, `UPDATE conveyor_workflows SET state=$2,error=$3,
 finished_at=CASE WHEN $2 IN ('completed','compensated','compensation_failed') THEN now() ELSE NULL END WHERE id=$1`, w.ID, state, w.Error)
	if err == nil {
		w.State = state
	}
	return err
}

func advanceWorkflow(ctx context.Context, tx pgx.Tx, w *Workflow) error {
	steps, err := loadSteps(ctx, tx, w.ID)
	if err != nil {
		return err
	}
	if w.State == WorkflowRunning {
		for _, s := range steps {
			if s.jobState != nil && (*s.jobState == string(StateDiscarded) || *s.jobState == string(StateCancelled)) {
				message := fmt.Sprintf("step %s %s", s.name, *s.jobState)
				w.Error = &message
				if err = setWorkflowState(ctx, tx, w, WorkflowCompensating); err != nil {
					return err
				}
				break
			}
		}
		if w.State == WorkflowRunning {
			completed := map[string]bool{}
			for _, s := range steps {
				completed[s.name] = s.jobState != nil && *s.jobState == string(StateCompleted)
			}
			all := true
			for i := range steps {
				s := &steps[i]
				if !completed[s.name] {
					all = false
				}
				if s.jobID != nil {
					continue
				}
				ready := true
				for _, dependency := range s.deps {
					if !completed[dependency] {
						ready = false
						break
					}
				}
				if ready {
					if err = createStepJob(ctx, tx, w.ID, s, false); err != nil {
						return err
					}
				}
			}
			if all {
				return setWorkflowState(ctx, tx, w, WorkflowCompleted)
			}
			return nil
		}
	}
	// Stop forward jobs that are not executing. Running jobs settle first: a
	// successful parallel branch must be included in the compensations.
	if _, err = tx.Exec(ctx, `UPDATE conveyor_jobs SET state='cancelled',finished_at=now(),lease_expires_at=NULL
 WHERE workflow_id=$1 AND NOT compensation AND state IN ('scheduled','available','retryable')`, w.ID); err != nil {
		return err
	}
	steps, err = loadSteps(ctx, tx, w.ID)
	if err != nil {
		return err
	}
	for _, s := range steps {
		if s.jobState != nil && *s.jobState == string(StateRunning) {
			return nil
		}
	}
	for i := len(steps) - 1; i >= 0; i-- {
		s := &steps[i]
		if s.jobState == nil || *s.jobState != string(StateCompleted) || s.compensationKind == nil {
			continue
		}
		if s.compensationID == nil {
			return createStepJob(ctx, tx, w.ID, s, true)
		}
		switch *s.compensationState {
		case string(StateCompleted):
			continue
		case string(StateDiscarded), string(StateCancelled):
			message := fmt.Sprintf("%s; compensation %s %s", *w.Error, s.name, *s.compensationState)
			w.Error = &message
			return setWorkflowState(ctx, tx, w, WorkflowCompensationFailed)
		default:
			return nil
		}
	}
	return setWorkflowState(ctx, tx, w, WorkflowCompensated)
}
