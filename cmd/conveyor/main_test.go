package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Easlkad/conveyor"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestCLIValidation(t *testing.T) {
	for _, args := range [][]string{{}, {"unknown"}, {"retry"}, {"job", "-1"}, {"retry", "12garbage"}, {"stats", "extra"}, {"cancel", "0"}} {
		if err := run(context.Background(), args, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
	if err := run(context.Background(), []string{"-h"}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresCLI(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("Postgres integration test skipped: set DATABASE_URL to run")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := fmt.Sprintf("conveyor_cli_test_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, `CREATE SCHEMA `+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec(ctx, `DROP SCHEMA `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			t.Error(err)
		}
	}()
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	isolatedURL := databaseURL + " search_path=" + schema
	if strings.HasPrefix(databaseURL, "postgres://") || strings.HasPrefix(databaseURL, "postgresql://") {
		u, e := url.Parse(databaseURL)
		if e != nil {
			t.Fatal(e)
		}
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		isolatedURL = u.String()
	}
	t.Setenv("DATABASE_URL", isolatedURL)
	exec := func(args ...string) []byte {
		t.Helper()
		var out, errOut bytes.Buffer
		if err := run(ctx, args, &out, &errOut); err != nil {
			t.Fatalf("%v: %v %s", args, err, errOut.String())
		}
		return out.Bytes()
	}
	exec("migrate")
	exec("migrate")
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var id int64
	if err = pool.QueryRow(ctx, `INSERT INTO conveyor_jobs(kind,queue,args) VALUES ('cli','default','{}') RETURNING id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	rawID := fmt.Sprint(id)
	for _, action := range []string{"cancel", "retry", "discard", "retry"} {
		var j conveyor.Job
		if err = json.Unmarshal(exec(action, rawID), &j); err != nil {
			t.Fatal(err)
		}
		expected := conveyor.StateAvailable
		if action == "cancel" {
			expected = conveyor.StateCancelled
		}
		if action == "discard" {
			expected = conveyor.StateDiscarded
		}
		if j.State != expected {
			t.Fatalf("%s=%s", action, j.State)
		}
	}
	var stats []conveyor.QueueStat
	if err = json.Unmarshal(exec("stats"), &stats); err != nil || len(stats) != 1 || stats[0].Count != 1 {
		t.Fatalf("stats=%v err=%v", stats, err)
	}
	var detail struct {
		Job    conveyor.Job
		Errors []conveyor.JobError
	}
	if err = json.Unmarshal(exec("job", rawID), &detail); err != nil || detail.Job.ID != id {
		t.Fatalf("detail=%v err=%v", detail, err)
	}
}
