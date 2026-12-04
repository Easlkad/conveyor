package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Email struct {
	To   string `json:"to"`
	Fail bool   `json:"fail"`
}

func (Email) Kind() string { return "monitor_email" }
func main() {
	if err := run(); err != nil {
		slog.Error("monitor example failed", "error", err)
		os.Exit(1)
	}
}
func run() error {
	check := flag.Bool("check", false, "Verify HTTP dashboard and metrics, then exit")
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("set DATABASE_URL")
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err = conveyor.Migrate(ctx, pool); err != nil {
		return err
	}
	var workers conveyor.Workers
	if err = conveyor.Register(&workers, func(ctx context.Context, j *conveyor.TypedJob[Email]) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		if j.Args.Fail && j.Attempt == 1 {
			return errors.New("simulated email outage")
		}
		return nil
	}); err != nil {
		return err
	}
	c, err := conveyor.NewClient(pool, &workers, conveyor.Config{Queues: map[string]int{"monitor": 2}, Metrics: conveyor.NewMetrics(), RetryBase: 200 * time.Millisecond})
	if err != nil {
		return err
	}
	var ids []int64
	for i, args := range []Email{{To: "ok@example.com"}, {To: "retry@example.com", Fail: true}, {To: "discard@example.com", Fail: true}} {
		attempts := 3
		if i == 2 {
			attempts = 1
		}
		j, e := c.Enqueue(ctx, args, conveyor.EnqueueOptions{Queue: "monitor", MaxAttempts: attempts})
		if e != nil {
			return e
		}
		ids = append(ids, j.ID)
	}
	if *check {
		*addr = "127.0.0.1:0"
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", c.MetricsHandler())
	mux.Handle("/", c.DashboardHandler())
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workerDone := make(chan error, 1)
	go func() { workerDone <- c.Run(runCtx) }()
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()
	defer func() {
		cancel()
		shutdownCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = server.Shutdown(shutdownCtx)
		<-serverDone
		<-workerDone
	}()
	base := "http://" + listener.Addr().String()
	fmt.Println("Dashboard:", base, "Metrics:", base+"/metrics")
	if !*check {
		select {
		case <-ctx.Done():
			return nil
		case err := <-workerDone:
			workerDone <- err
			return fmt.Errorf("workers stopped: %v", err)
		case err := <-serverDone:
			serverDone <- err
			return err
		}
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		terminal := 0
		for _, id := range ids {
			j, e := c.GetJob(ctx, id)
			if e != nil {
				return e
			}
			if j.State == conveyor.StateCompleted || j.State == conveyor.StateDiscarded {
				terminal++
			}
		}
		if terminal == 3 {
			break
		}
		if time.Now().After(deadline) {
			return errors.New("jobs timed out")
		}
		time.Sleep(25 * time.Millisecond)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	for _, path := range []string{"/", "/jobs/" + fmt.Sprint(ids[1]), "/static/dashboard/htmx.min.js", "/metrics"} {
		response, e := client.Get(base + path)
		if e != nil {
			return e
		}
		body, e := io.ReadAll(response.Body)
		response.Body.Close()
		if e != nil {
			return e
		}
		if response.StatusCode != 200 {
			return fmt.Errorf("%s status %d", path, response.StatusCode)
		}
		if path == "/metrics" {
			for _, expected := range []string{`conveyor_job_outcomes_total{kind="monitor_email",outcome="completed",queue="monitor"} 2`, `conveyor_job_outcomes_total{kind="monitor_email",outcome="discarded",queue="monitor"} 1`, `conveyor_retries_total{kind="monitor_email",queue="monitor"} 1`} {
				if !strings.Contains(string(body), expected) {
					return fmt.Errorf("missing metric %s", expected)
				}
			}
		}
	}
	fmt.Println("PASS dashboard + local htmx + job detail + worker metrics (2 completed, 1 discarded, 1 retry)")
	return nil
}
