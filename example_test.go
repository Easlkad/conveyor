package conveyor_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5/pgxpool"
)

type EmailArgs struct {
	To string `json:"to"`
}

func (EmailArgs) Kind() string { return "email" }

func ExampleRegister() {
	var workers conveyor.Workers
	err := conveyor.Register(&workers, func(ctx context.Context, j *conveyor.TypedJob[EmailArgs]) error {
		// Use j.ID as the email provider's idempotency key; honor ctx cancellation.
		fmt.Println(j.Args.To)
		return ctx.Err()
	})
	fmt.Println(err)
	// Output: <nil>
}

func ExampleSequence() {
	steps := conveyor.Sequence(
		conveyor.WorkflowStep{Name: "payment", Args: EmailArgs{To: "billing@example.com"}},
		conveyor.WorkflowStep{Name: "shipping", Args: EmailArgs{To: "shipping@example.com"}},
	)
	fmt.Println(steps[0].Name, steps[0].DependsOn)
	fmt.Println(steps[1].Name, steps[1].DependsOn)
	// Output:
	// payment []
	// shipping [payment]
}

func ExampleDependencyOutput() {
	type Payment struct {
		Receipt string `json:"receipt"`
	}
	job := conveyor.Job{Inputs: map[string]json.RawMessage{"payment": json.RawMessage(`{"receipt":"receipt-42"}`)}}
	output, err := conveyor.DependencyOutput[Payment](job, "payment")
	fmt.Println(output.Receipt, err)
	// Output: receipt-42 <nil>
}

// This database example is compiled by go test, but not automatically executed.
// The caller owns the transaction and commits application data and job together.
func ExampleClient_EnqueueTx() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	if err = conveyor.Migrate(ctx, pool); err != nil {
		panic(err)
	}
	producer, err := conveyor.NewClient(pool, nil, conveyor.Config{})
	if err != nil {
		panic(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		panic(err)
	}
	defer tx.Rollback(context.Background())
	// orders is an application-owned table, not created by Conveyor's migrations.
	if _, err = tx.Exec(ctx, `INSERT INTO orders(id) VALUES ($1)`, 42); err != nil {
		panic(err)
	}
	_, err = producer.EnqueueTx(ctx, tx, EmailArgs{To: "alice@example.com"}, conveyor.EnqueueOptions{Queue: "emails", UniqueKey: "order:42:confirmation"})
	if err != nil {
		panic(err)
	}
	if err = tx.Commit(ctx); err != nil {
		panic(err)
	}
}

// This example is compiled without starting a worker or contacting Postgres.
func ExampleNewClient() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	if err = conveyor.Migrate(ctx, pool); err != nil {
		panic(err)
	}
	var workers conveyor.Workers
	if err = conveyor.Register(&workers, func(ctx context.Context, j *conveyor.TypedJob[EmailArgs]) error { return ctx.Err() }); err != nil {
		panic(err)
	}
	client, err := conveyor.NewClient(pool, &workers, conveyor.Config{Queues: map[string]int{"emails": 4}, Metrics: conveyor.NewMetrics()})
	if err != nil {
		panic(err)
	}
	if err = client.Run(ctx); err != nil {
		panic(err)
	}
}
