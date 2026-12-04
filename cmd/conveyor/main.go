package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"time"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("conveyor", flag.ContinueOnError)
	flags.SetOutput(errOut)
	addr := flags.String("addr", "127.0.0.1:8080", "Dashboard listen address (serve command)")
	flags.Usage = func() {
		fmt.Fprintln(errOut, "Usage: conveyor [-addr 127.0.0.1:8080] migrate|stats|serve|job <id>|retry <id>|cancel <id>|discard <id>\nConnection: DATABASE_URL")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	args = flags.Args()
	if len(args) == 0 {
		flags.Usage()
		return errors.New("command required")
	}
	var id int64
	switch args[0] {
	case "migrate", "stats", "serve":
		if len(args) != 1 {
			return errors.New("unexpected arguments")
		}
	case "job", "retry", "cancel", "discard":
		if len(args) != 2 {
			return errors.New("positive job ID required")
		}
		var err error
		id, err = strconv.ParseInt(args[1], 10, 64)
		if err != nil || id <= 0 {
			return errors.New("positive job ID required")
		}
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("set DATABASE_URL")
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	c, err := conveyor.NewClient(pool, nil, conveyor.Config{})
	if err != nil {
		return err
	}
	requestCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var result any
	switch args[0] {
	case "migrate":
		if err = conveyor.Migrate(requestCtx, pool); err == nil {
			_, err = fmt.Fprintln(out, "Migrations applied")
		}
		return err
	case "stats":
		result, err = c.Stats(requestCtx)
	case "job":
		var j *conveyor.Job
		j, err = c.GetJob(requestCtx, id)
		if err == nil {
			var history []conveyor.JobError
			history, err = c.JobErrors(requestCtx, id)
			result = struct {
				Job    *conveyor.Job
				Errors []conveyor.JobError
			}{j, history}
		}
	case "retry":
		result, err = c.Retry(requestCtx, id)
	case "cancel":
		result, err = c.Cancel(requestCtx, id)
	case "discard":
		result, err = c.Discard(requestCtx, id)
	case "serve":
		return conveyor.ServeDashboard(ctx, c, *addr)
	}
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}
