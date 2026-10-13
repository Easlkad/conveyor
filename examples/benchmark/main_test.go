package main

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"os"
	"testing"
	"time"
)

func TestQuantilesAndWorkerValidation(t *testing.T) {
	samples := make([]float64, 100)
	for i := range samples {
		samples[i] = float64(100 - i)
	}
	q := quantiles(samples)
	if q.P50 != 50 || q.P99 != 99 {
		t.Fatalf("percentiles=%+v", q)
	}
	q = quantiles([]float64{7})
	if q.P50 != 7 || q.P99 != 7 {
		t.Fatal(q)
	}
	for _, bad := range []string{"", "0", "-1", "1,1", "257", "x"} {
		if _, err := parseWorkers(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}
func TestPostgresBenchmark(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("Postgres integration test skipped: set DATABASE_URL to run")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	r, err := runTrial(ctx, pool, url, 20, 5, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if r.Jobs != 20 || r.JobsPerSecond <= 0 || r.Completion.P99 < r.Completion.P50 || r.Wait.P50 < 0 || r.Service.P50 <= 0 {
		t.Fatalf("invalid report: %+v", r)
	}
}
