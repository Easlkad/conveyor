// Command order demonstrates payment -> stock -> shipping and reverse saga
// compensation. It checks actual persisted business state for both outcomes.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5/pgxpool"
)

type payArgs struct {
	OrderID string `json:"order_id"`
}

func (payArgs) Kind() string { return "order_pay" }

type stockArgs struct {
	OrderID string `json:"order_id"`
}

func (stockArgs) Kind() string { return "order_stock" }

type shipArgs struct {
	OrderID string `json:"order_id"`
	Fail    bool   `json:"fail"`
}

func (shipArgs) Kind() string { return "order_ship" }

type releaseArgs struct {
	OrderID string `json:"order_id"`
}

func (releaseArgs) Kind() string { return "order_release" }

type refundArgs struct {
	OrderID string `json:"order_id"`
}

func (refundArgs) Kind() string { return "order_refund" }

type receipt struct {
	ID string `json:"id"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func register(workers *conveyor.Workers, pool *pgxpool.Pool) error {
	if err := conveyor.RegisterStep(workers, func(ctx context.Context, j *conveyor.TypedJob[payArgs]) (receipt, error) {
		tag, err := pool.Exec(ctx, `UPDATE conveyor_example_orders SET paid=true WHERE id=$1`, j.Args.OrderID)
		if err != nil {
			return receipt{}, err
		}
		if tag.RowsAffected() != 1 {
			return receipt{}, errors.New("order missing")
		}
		return receipt{"payment:" + j.Args.OrderID}, nil
	}); err != nil {
		return err
	}
	if err := conveyor.RegisterStep(workers, func(ctx context.Context, j *conveyor.TypedJob[stockArgs]) (receipt, error) {
		payment, err := conveyor.DependencyOutput[receipt](j.Job, "payment")
		if err != nil {
			return receipt{}, err
		}
		if payment.ID != "payment:"+j.Args.OrderID {
			return receipt{}, errors.New("wrong payment receipt")
		}
		tag, err := pool.Exec(ctx, `UPDATE conveyor_example_orders SET reserved=true WHERE id=$1 AND paid`, j.Args.OrderID)
		if err != nil {
			return receipt{}, err
		}
		if tag.RowsAffected() != 1 {
			return receipt{}, errors.New("payment required")
		}
		return receipt{"stock:" + j.Args.OrderID}, nil
	}); err != nil {
		return err
	}
	if err := conveyor.RegisterStep(workers, func(ctx context.Context, j *conveyor.TypedJob[shipArgs]) (receipt, error) {
		stock, err := conveyor.DependencyOutput[receipt](j.Job, "stock")
		if err != nil {
			return receipt{}, err
		}
		if stock.ID != "stock:"+j.Args.OrderID {
			return receipt{}, errors.New("wrong stock receipt")
		}
		if j.Args.Fail {
			return receipt{}, errors.New("simulated shipping outage")
		}
		tag, err := pool.Exec(ctx, `UPDATE conveyor_example_orders SET shipped=true WHERE id=$1 AND paid AND reserved`, j.Args.OrderID)
		if err != nil {
			return receipt{}, err
		}
		if tag.RowsAffected() != 1 {
			return receipt{}, errors.New("payment and stock required")
		}
		return receipt{"shipment:" + j.Args.OrderID}, nil
	}); err != nil {
		return err
	}
	if err := conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[releaseArgs]) error {
		stock, err := conveyor.DependencyOutput[receipt](j.Job, "stock")
		if err != nil {
			return err
		}
		if stock.ID != "stock:"+j.Args.OrderID {
			return errors.New("wrong release receipt")
		}
		tag, err := pool.Exec(ctx, `UPDATE conveyor_example_orders SET reserved=false WHERE id=$1 AND NOT shipped`, j.Args.OrderID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("shipped order cannot release stock")
		}
		return nil
	}); err != nil {
		return err
	}
	return conveyor.Register(workers, func(ctx context.Context, j *conveyor.TypedJob[refundArgs]) error {
		payment, err := conveyor.DependencyOutput[receipt](j.Job, "payment")
		if err != nil {
			return err
		}
		if payment.ID != "payment:"+j.Args.OrderID {
			return errors.New("wrong refund receipt")
		}
		tag, err := pool.Exec(ctx, `UPDATE conveyor_example_orders SET paid=false WHERE id=$1 AND NOT reserved AND NOT shipped`, j.Args.OrderID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("stock must be released before refund")
		}
		return nil
	})
}

func run() (resultErr error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("set DATABASE_URL to run the order workflow example")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err = conveyor.Migrate(ctx, pool); err != nil {
		return err
	}
	if _, err = pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS conveyor_example_orders (
 id text PRIMARY KEY,paid boolean NOT NULL DEFAULT false,reserved boolean NOT NULL DEFAULT false,shipped boolean NOT NULL DEFAULT false)`); err != nil {
		return err
	}
	var workers conveyor.Workers
	if err = register(&workers, pool); err != nil {
		return err
	}
	client, err := conveyor.NewClient(pool, &workers, conveyor.Config{Queues: map[string]int{"orders": 4}, RescueInterval: 50 * time.Millisecond, RetryBase: 50 * time.Millisecond, RetryMax: 200 * time.Millisecond})
	if err != nil {
		return err
	}
	type scenario struct {
		id       string
		workflow *conveyor.Workflow
		fail     bool
	}
	var scenarios []scenario
	prefix := fmt.Sprintf("order-%d", time.Now().UnixNano())
	for _, fail := range []bool{false, true} {
		id := fmt.Sprintf("%s-%t", prefix, fail)
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO conveyor_example_orders(id) VALUES ($1)`, id); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		opts := conveyor.EnqueueOptions{Queue: "orders", MaxAttempts: 2}
		workflow, err := client.StartWorkflowTx(ctx, tx, "order", conveyor.Sequence(
			conveyor.WorkflowStep{Name: "payment", Args: payArgs{id}, Compensation: refundArgs{id}, Options: opts},
			conveyor.WorkflowStep{Name: "stock", Args: stockArgs{id}, Compensation: releaseArgs{id}, Options: opts},
			conveyor.WorkflowStep{Name: "shipping", Args: shipArgs{id, fail}, Options: opts},
		))
		if err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if err = tx.Commit(ctx); err != nil {
			return err
		}
		scenarios = append(scenarios, scenario{id, workflow, fail})
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		err := client.Run(runCtx)
		done <- err
		if err != nil {
			cancel()
		}
	}()
	defer func() { stop(); resultErr = errors.Join(resultErr, <-done) }()
	for _, scenario := range scenarios {
		want := conveyor.WorkflowCompleted
		if scenario.fail {
			want = conveyor.WorkflowCompensated
		}
		for {
			w, err := client.GetWorkflow(ctx, scenario.workflow.ID)
			if err != nil {
				return err
			}
			if w.State == conveyor.WorkflowCompensationFailed {
				return fmt.Errorf("workflow %d compensation failed: %v", w.ID, w.Error)
			}
			if w.State == want {
				break
			}
			timer := time.NewTimer(20 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		var paid, reserved, shipped bool
		if err = pool.QueryRow(ctx, `SELECT paid,reserved,shipped FROM conveyor_example_orders WHERE id=$1`, scenario.id).Scan(&paid, &reserved, &shipped); err != nil {
			return err
		}
		expected := !scenario.fail
		if paid != expected || reserved != expected || shipped != expected {
			return fmt.Errorf("wrong order state: paid=%v reserved=%v shipped=%v", paid, reserved, shipped)
		}
		fmt.Printf("workflow=%d state=%s paid=%v reserved=%v shipped=%v\n", scenario.workflow.ID, want, paid, reserved, shipped)
	}
	return nil
}
