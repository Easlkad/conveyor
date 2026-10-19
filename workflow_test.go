package conveyor

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type flowArgs struct {
	Step string `json:"step"`
}

func (flowArgs) Kind() string { return "flow" }

type undoArgs struct {
	Step string `json:"step"`
}

func (undoArgs) Kind() string { return "undo" }

func TestWorkflowGraphValidation(t *testing.T) {
	valid := []WorkflowStep{{Name: "join", Args: flowArgs{}, DependsOn: []string{"b", "a"}}, {Name: "a", Args: flowArgs{}}, {Name: "b", Args: flowArgs{}}}
	prepared, err := prepareWorkflow("graph", valid)
	if err != nil {
		t.Fatal(err)
	}
	if prepared[2].name != "join" {
		t.Fatalf("not topological: %+v", prepared)
	}
	for _, steps := range [][]WorkflowStep{
		nil, {{Name: "a", Args: flowArgs{}, DependsOn: []string{"missing"}}},
		{{Name: "a", Args: flowArgs{}, DependsOn: []string{"b"}}, {Name: "b", Args: flowArgs{}, DependsOn: []string{"a"}}},
		{{Name: "a", Args: flowArgs{}}, {Name: "a", Args: flowArgs{}}},
		{{Name: "a", Args: flowArgs{}, DependsOn: []string{"b", "b"}}, {Name: "b", Args: flowArgs{}}},
		{{Name: "", Args: flowArgs{}}}, {{Name: "a", Args: emptyArgs{}}},
		{{Name: "a", Args: flowArgs{}, Options: EnqueueOptions{MaxAttempts: -1}}},
		{{Name: "a", Args: flowArgs{}, Options: EnqueueOptions{UniqueKey: "owned"}}},
	} {
		if _, err := prepareWorkflow("invalid", steps); err == nil {
			t.Fatalf("invalid graph accepted %+v", steps)
		}
	}
	sequence := Sequence(valid[1], valid[2])
	if !reflect.DeepEqual(sequence[1].DependsOn, []string{"a"}) || len(valid[2].DependsOn) != 0 {
		t.Fatal("sequence altered original graph")
	}
}

func TestStepOutputEncoding(t *testing.T) {
	var workers Workers
	if err := RegisterStep(&workers, func(context.Context, *TypedJob[flowArgs]) (float64, error) { return math.NaN(), nil }); err != nil {
		t.Fatal(err)
	}
	if err := execute(context.Background(), workers.handlers["flow"], &Job{Args: json.RawMessage(`{}`)}); err == nil {
		t.Fatal("invalid output accepted")
	}
	if _, err := DependencyOutput[int](Job{}, "missing"); err == nil {
		t.Fatal("missing output accepted")
	}
	if _, err := DependencyOutput[int](Job{Inputs: map[string]json.RawMessage{"x": json.RawMessage(`"text"`)}}, "x"); err == nil {
		t.Fatal("invalid output type accepted")
	}
}

func TestPostgresWorkflowSequenceOutputAndTransaction(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	if err := RegisterStep(&workers, func(_ context.Context, j *TypedJob[flowArgs]) (int, error) {
		if j.StepName == nil || j.WorkflowID == nil {
			return 0, errors.New("missing workflow metadata")
		}
		switch j.Args.Step {
		case "pay":
			return 10, nil
		case "stock":
			v, err := DependencyOutput[int](j.Job, "pay")
			return v + 1, err
		default:
			v, err := DependencyOutput[int](j.Job, "stock")
			return v + 1, err
		}
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{RescueInterval: 10 * time.Millisecond})
	steps := Sequence(WorkflowStep{Name: "pay", Args: flowArgs{"pay"}}, WorkflowStep{Name: "stock", Args: flowArgs{"stock"}}, WorkflowStep{Name: "ship", Args: flowArgs{"ship"}})
	for _, commit := range []bool{false, true} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		w, err := c.StartWorkflowTx(ctx, tx, "order", steps)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if _, err = c.GetWorkflow(ctx, w.ID); !errors.Is(err, pgx.ErrNoRows) {
			_ = tx.Rollback(ctx)
			t.Fatalf("uncommitted flow visible: %v", err)
		}
		if commit {
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		if !commit {
			var n int
			if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&n); err != nil || n != 0 {
				t.Fatalf("rollback leaked roots %d %v", n, err)
			}
			continue
		}
		initial, err := c.GetWorkflow(ctx, w.ID)
		if err != nil || initial.Steps[0].Job == nil || initial.Steps[1].Job != nil {
			t.Fatalf("roots: %+v %v", initial, err)
		}
		startClient(t, c)
		waitFor(t, func() bool { w, err := c.GetWorkflow(ctx, w.ID); return err == nil && w.State == WorkflowCompleted })
		final, err := c.GetWorkflow(ctx, w.ID)
		if err != nil {
			t.Fatal(err)
		}
		if final.FinishedAt == nil || string(final.Steps[2].Job.Output) != "12" {
			t.Fatalf("output: %+v", final)
		}
	}
}

func TestPostgresWorkflowDAGParallelJoinAcrossClients(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	branchStarted := make(chan string, 2)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	if err := RegisterStep(&workers, func(ctx context.Context, j *TypedJob[flowArgs]) (int, error) {
		switch j.Args.Step {
		case "root":
			return 2, nil
		case "a", "b":
			branchStarted <- j.Args.Step
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			v, err := DependencyOutput[int](j.Job, "root")
			return v + 1, err
		default:
			a, err := DependencyOutput[int](j.Job, "a")
			if err != nil {
				return 0, err
			}
			b, err := DependencyOutput[int](j.Job, "b")
			return a + b, err
		}
	}); err != nil {
		t.Fatal(err)
	}
	config := Config{RescueInterval: 10 * time.Millisecond}
	c1 := testClient(t, pool, &workers, config)
	c2 := testClient(t, pool, &workers, config)
	w, err := c1.StartWorkflow(ctx, "dag", []WorkflowStep{{Name: "join", Args: flowArgs{"join"}, DependsOn: []string{"a", "b"}}, {Name: "a", Args: flowArgs{"a"}, DependsOn: []string{"root"}}, {Name: "b", Args: flowArgs{"b"}, DependsOn: []string{"root"}}, {Name: "root", Args: flowArgs{"root"}}})
	if err != nil {
		t.Fatal(err)
	}
	startClient(t, c1)
	startClient(t, c2)
	t.Cleanup(unblock)
	for i := 0; i < 2; i++ {
		select {
		case <-branchStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("branches did not run concurrently")
		}
	}
	pending, err := c1.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range pending.Steps {
		if s.Name == "join" && s.Job != nil {
			t.Fatal("join enqueued before dependencies completed")
		}
	}
	unblock()
	waitFor(t, func() bool { w, err := c1.GetWorkflow(ctx, w.ID); return err == nil && w.State == WorkflowCompleted })
	final, err := c1.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range final.Steps {
		if s.Job.Attempt != 1 {
			t.Fatalf("duplicate execution: %+v", s.Job)
		}
		if s.Name == "join" && string(s.Job.Output) != "6" {
			t.Fatalf("join output: %s", s.Job.Output)
		}
	}
}

func TestPostgresWorkflowSagaReverseOrderAndRetry(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	var mu sync.Mutex
	var events []string
	record := func(s string) { mu.Lock(); defer mu.Unlock(); events = append(events, s) }
	if err := RegisterStep(&workers, func(_ context.Context, j *TypedJob[flowArgs]) (string, error) {
		if j.Args.Step == "ship" {
			record("ship")
			return "", errors.New("shipping unavailable")
		}
		record(j.Args.Step)
		return j.Args.Step + "-receipt", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := Register(&workers, func(_ context.Context, j *TypedJob[undoArgs]) error {
		output, err := DependencyOutput[string](j.Job, j.Args.Step)
		if err != nil {
			return err
		}
		if output != j.Args.Step+"-receipt" {
			return errors.New("wrong forward output")
		}
		record("undo-" + j.Args.Step)
		if j.Args.Step == "stock" && j.Attempt == 1 {
			return errors.New("transient compensation failure")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{RescueInterval: 10 * time.Millisecond})
	w, err := c.StartWorkflow(ctx, "saga", Sequence(
		WorkflowStep{Name: "pay", Args: flowArgs{"pay"}, Compensation: undoArgs{"pay"}, Options: EnqueueOptions{MaxAttempts: 2}},
		WorkflowStep{Name: "stock", Args: flowArgs{"stock"}, Compensation: undoArgs{"stock"}, Options: EnqueueOptions{MaxAttempts: 2}},
		WorkflowStep{Name: "ship", Args: flowArgs{"ship"}, Options: EnqueueOptions{MaxAttempts: 1}},
		WorkflowStep{Name: "email", Args: flowArgs{"email"}},
	))
	if err != nil {
		t.Fatal(err)
	}
	startClient(t, c)
	waitFor(t, func() bool { w, err := c.GetWorkflow(ctx, w.ID); return err == nil && w.State == WorkflowCompensated })
	mu.Lock()
	got := append([]string{}, events...)
	mu.Unlock()
	want := []string{"pay", "stock", "ship", "undo-stock", "undo-stock", "undo-pay"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("saga events %v != %v", got, want)
	}
	final, err := c.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.Error == nil || final.Steps[3].Job != nil || final.Steps[1].Compensation.Attempt != 2 {
		t.Fatalf("saga state %+v", final)
	}
}

func TestPostgresWorkflowFailureWaitsForParallelSuccess(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	if err := RegisterStep(&workers, func(ctx context.Context, j *TypedJob[flowArgs]) (string, error) {
		if j.Args.Step == "slow" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			return "receipt", nil
		}
		<-started
		return "", errors.New("branch failure")
	}); err != nil {
		t.Fatal(err)
	}
	if err := Register(&workers, func(_ context.Context, j *TypedJob[undoArgs]) error {
		v, err := DependencyOutput[string](j.Job, "slow")
		if err != nil {
			return err
		}
		if v != "receipt" {
			return errors.New("wrong receipt")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{Queues: map[string]int{"default": 2}, RescueInterval: 10 * time.Millisecond})
	w, err := c.StartWorkflow(ctx, "parallel-failure", []WorkflowStep{{Name: "slow", Args: flowArgs{"slow"}, Compensation: undoArgs{"slow"}}, {Name: "fail", Args: flowArgs{"fail"}, Options: EnqueueOptions{MaxAttempts: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	startClient(t, c)
	t.Cleanup(unblock)
	waitFor(t, func() bool { w, err := c.GetWorkflow(ctx, w.ID); return err == nil && w.State == WorkflowCompensating })
	pending, err := c.GetWorkflow(ctx, w.ID)
	if err != nil || pending.Steps[0].Compensation != nil {
		t.Fatalf("compensated before running branch settled: %+v %v", pending, err)
	}
	unblock()
	waitFor(t, func() bool { w, err := c.GetWorkflow(ctx, w.ID); return err == nil && w.State == WorkflowCompensated })
	final, err := c.GetWorkflow(ctx, w.ID)
	if err != nil || final.Steps[0].Compensation == nil || final.Steps[0].Compensation.State != StateCompleted {
		t.Fatalf("missed parallel compensation: %+v %v", final, err)
	}
}

func TestPostgresWorkflowCompensationFailure(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	if err := RegisterStep(&workers, func(_ context.Context, j *TypedJob[flowArgs]) (string, error) {
		if j.Args.Step == "fail" {
			return "", errors.New("failure")
		}
		return "ok", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := Register(&workers, func(context.Context, *TypedJob[undoArgs]) error { return errors.New("refund unavailable") }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{RescueInterval: 10 * time.Millisecond})
	w, err := c.StartWorkflow(ctx, "failed-refund", Sequence(WorkflowStep{Name: "pay", Args: flowArgs{"pay"}, Compensation: undoArgs{"pay"}, Options: EnqueueOptions{MaxAttempts: 1}}, WorkflowStep{Name: "fail", Args: flowArgs{"fail"}, Options: EnqueueOptions{MaxAttempts: 1}}))
	if err != nil {
		t.Fatal(err)
	}
	startClient(t, c)
	waitFor(t, func() bool {
		w, err := c.GetWorkflow(ctx, w.ID)
		return err == nil && w.State == WorkflowCompensationFailed
	})
	final, err := c.GetWorkflow(ctx, w.ID)
	if err != nil || final.Error == nil || final.FinishedAt == nil || final.Steps[0].Compensation.State != StateDiscarded {
		t.Fatalf("failed compensation: %+v %v", final, err)
	}
}

func TestPostgresWorkflowReconciliationCrashRecoveryAndFairness(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	if err := RegisterStep(&workers, func(context.Context, *TypedJob[flowArgs]) (int, error) { return 9, nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{RescueInterval: 10 * time.Millisecond})
	// More than one maintenance batch of stalled workflows cannot starve a later one.
	for i := 0; i < 33; i++ {
		if _, err := c.StartWorkflow(ctx, "stalled", []WorkflowStep{{Name: "unknown", Args: badArgs{}}}); err != nil {
			t.Fatal(err)
		}
	}
	w, err := c.StartWorkflow(ctx, "restart", Sequence(WorkflowStep{Name: "a", Args: flowArgs{}}, WorkflowStep{Name: "b", Args: flowArgs{}}))
	if err != nil {
		t.Fatal(err)
	}
	job, err := c.claim(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after the output+completion transaction commits, before
	// the next job is created. A new client reconciles from durable state.
	job.Output = json.RawMessage(`7`)
	if err = c.finish(ctx, job, nil); err != nil {
		t.Fatal(err)
	}
	restarted := testClient(t, pool, &workers, Config{RescueInterval: 10 * time.Millisecond})
	startClient(t, restarted)
	waitFor(t, func() bool {
		w, err := restarted.GetWorkflow(ctx, w.ID)
		return err == nil && w.State == WorkflowCompleted
	})
	final, err := restarted.GetWorkflow(ctx, w.ID)
	if err != nil || string(final.Steps[0].Job.Output) != "7" || final.Steps[1].Job.Attempt != 1 {
		t.Fatalf("restart: %+v %v", final, err)
	}
}

func TestPostgresWorkflowAdvancementRollback(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	if err := Register(&workers, func(context.Context, *TypedJob[flowArgs]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{})
	w, err := c.StartWorkflow(ctx, "atomic-advance", Sequence(WorkflowStep{Name: "a", Args: flowArgs{}}, WorkflowStep{Name: "b", Args: flowArgs{}}))
	if err != nil {
		t.Fatal(err)
	}
	job, err := c.claim(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	if err = c.finish(ctx, job, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `ALTER TABLE conveyor_jobs ADD CONSTRAINT reject_next_step CHECK (step_name IS DISTINCT FROM 'b')`); err != nil {
		t.Fatal(err)
	}
	if err = c.advanceWorkflows(ctx); err == nil {
		t.Fatal("expected metadata write failure")
	}
	var count int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("orphan job after rollback: %d %v", count, err)
	}
	snapshot, err := c.GetWorkflow(ctx, w.ID)
	if err != nil || snapshot.Steps[1].Job != nil {
		t.Fatalf("partial advancement: %+v %v", snapshot, err)
	}
	if _, err = pool.Exec(ctx, `ALTER TABLE conveyor_jobs DROP CONSTRAINT reject_next_step`); err != nil {
		t.Fatal(err)
	}
	if err = c.advanceWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM conveyor_jobs`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("recovery enqueue: %d %v", count, err)
	}
}

func TestPostgresPermanentErrorDiscardsAndCompensates(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	var workers Workers
	var undone sync.WaitGroup
	undone.Add(1)
	if err := RegisterStep(&workers, func(_ context.Context, j *TypedJob[flowArgs]) (string, error) {
		if j.Args.Step == "charge" {
			return "", Permanent(errors.New("card declined"))
		}
		return "held", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := Register(&workers, func(context.Context, *TypedJob[undoArgs]) error { undone.Done(); return nil }); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{RescueInterval: 10 * time.Millisecond})
	single, err := c.Enqueue(ctx, flowArgs{"charge"}, EnqueueOptions{MaxAttempts: 5})
	if err != nil {
		t.Fatal(err)
	}
	w, err := c.StartWorkflow(ctx, "declined", Sequence(
		WorkflowStep{Name: "hold", Args: flowArgs{"hold"}, Compensation: undoArgs{"hold"}},
		WorkflowStep{Name: "charge", Args: flowArgs{"charge"}, Options: EnqueueOptions{MaxAttempts: 25}},
	))
	if err != nil {
		t.Fatal(err)
	}
	startClient(t, c)
	waitFor(t, func() bool { w, err := c.GetWorkflow(ctx, w.ID); return err == nil && w.State == WorkflowCompensated })
	undone.Wait()
	final, err := c.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if j := final.Steps[1].Job; j.State != StateDiscarded || j.Attempt != 1 {
		t.Fatalf("permanent step ran %d times, ended %s", j.Attempt, j.State)
	}
	waitFor(t, func() bool { j, err := c.GetJob(ctx, single.ID); return err == nil && j.State == StateDiscarded })
	j, err := c.GetJob(ctx, single.ID)
	if err != nil || j.Attempt != 1 {
		t.Fatalf("permanent job: %+v %v", j, err)
	}
	var message string
	if err = pool.QueryRow(ctx, `SELECT error FROM conveyor_job_errors WHERE job_id=$1`, single.ID).Scan(&message); err != nil || message != "card declined" {
		t.Fatalf("recorded error %q %v", message, err)
	}
}
