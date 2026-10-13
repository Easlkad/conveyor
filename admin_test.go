package conveyor

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestPostgresAdminTransitions(t *testing.T) {
	pool := testPool(t)
	c := testClient(t, pool, nil, Config{})
	ctx := context.Background()
	j, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Retry(ctx, j.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("retry available: %v", err)
	}
	claimed, err := c.claim(ctx, "default") // enqueue-only client cannot claim unregistered kinds
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unregistered claim: %v %v", claimed, err)
	}
	c.kinds = []string{j.Kind}
	claimed, err = c.claim(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	if err = c.finish(ctx, claimed, errors.New("failure")); err != nil {
		t.Fatal(err)
	}
	j, err = c.Retry(ctx, j.ID)
	if err != nil || j.Attempt != 1 || j.MaxAttempts != 2 || j.State != StateAvailable {
		t.Fatalf("retry=%+v err=%v", j, err)
	}
	history, err := c.JobErrors(ctx, j.ID)
	if err != nil || len(history) != 1 || history[0].Error != "failure" {
		t.Fatalf("history=%v err=%v", history, err)
	}
	claimed, err = c.claim(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	j, err = c.Discard(ctx, j.ID)
	if err != nil || j.State != StateDiscarded || j.LeaseExpiresAt != nil {
		t.Fatalf("discard=%+v err=%v", j, err)
	}
	if err = c.finish(ctx, claimed, nil); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale finish: %v", err)
	}
	if err = c.renew(ctx, claimed); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale heartbeat: %v", err)
	}
	if _, err = c.Retry(ctx, 99999); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing=%v", err)
	}
	wf, err := c.StartWorkflow(ctx, "admin-test", []WorkflowStep{{Name: "first", Args: testArgs{}}})
	if err != nil {
		t.Fatal(err)
	}
	// Reconciliation creates the forward job.
	if err = c.advanceWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	var workflowJob int64
	if err = pool.QueryRow(ctx, `SELECT id FROM conveyor_jobs WHERE workflow_id=$1`, wf.ID).Scan(&workflowJob); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Discard(ctx, workflowJob); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Retry(ctx, workflowJob); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("workflow retry=%v", err)
	}
	if err = c.advanceWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	wf, err = c.GetWorkflow(ctx, wf.ID)
	if err != nil || wf.State == "running" {
		t.Fatalf("workflow not reconciled: %+v %v", wf, err)
	}
}

func TestPostgresAdminListingAndDashboard(t *testing.T) {
	pool := testPool(t)
	c := testClient(t, pool, nil, Config{})
	ctx := context.Background()
	for i := 0; i < 53; i++ {
		if _, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{Queue: "<script>alert(1)</script>"}); err != nil {
			t.Fatal(err)
		}
	}
	jobs, err := c.ListJobs(ctx, JobFilter{})
	if err != nil || len(jobs) != 50 {
		t.Fatalf("page=%d err=%v", len(jobs), err)
	}
	next, err := c.ListJobs(ctx, JobFilter{BeforeID: jobs[49].ID})
	if err != nil || len(next) != 3 || next[0].ID >= jobs[49].ID {
		t.Fatalf("cursor: %v %v", next, err)
	}
	if _, err = c.ListJobs(ctx, JobFilter{State: "bad"}); err == nil {
		t.Fatal("invalid state accepted")
	}
	h := c.DashboardHandler()
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
	w := get("/")
	if w.Code != 200 || strings.Contains(w.Body.String(), "<script>alert(1)</script>") || !strings.Contains(w.Body.String(), "Older jobs") {
		t.Fatalf("dashboard: %d %s", w.Code, w.Body.String())
	}
	for _, path := range []string{"/static/dashboard/style.css", "/static/dashboard/htmx.min.js"} {
		if w = get(path); w.Code != 200 || w.Body.Len() == 0 {
			t.Fatalf("asset %s: %d", path, w.Code)
		}
	}
	if w = get("/?state=bad"); w.Code != 400 {
		t.Fatalf("filter=%d", w.Code)
	}
	if w = get("/jobs/999999"); w.Code != 404 {
		t.Fatalf("missing=%d", w.Code)
	}
	id := jobs[0].ID
	w = get(fmt.Sprintf("/jobs/%d", id))
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	match := regexp.MustCompile(`name="csrf" value="([^"]+)"`).FindStringSubmatch(w.Body.String())
	if len(match) != 2 {
		t.Fatal("missing CSRF")
	}
	post := func(token, origin string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", fmt.Sprintf("/jobs/%d/discard", id), strings.NewReader(url.Values{"csrf": {token}}.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		h.ServeHTTP(w, r)
		return w
	}
	if w = post("bad", ""); w.Code != 403 {
		t.Fatalf("csrf=%d", w.Code)
	}
	if w = post(match[1], "https://evil.example"); w.Code != 403 {
		t.Fatalf("cross origin=%d", w.Code)
	}
	if w = post(match[1], ""); w.Code != 303 {
		t.Fatalf("discard=%d %s", w.Code, w.Body.String())
	}
	if w = post(match[1], ""); w.Code != 409 {
		t.Fatalf("terminal discard=%d", w.Code)
	}
	j, err := c.GetJob(ctx, id)
	if err != nil || j.State != StateDiscarded {
		t.Fatalf("state=%v err=%v", j, err)
	}
}

func TestPostgresMetricsWorkerAndScrape(t *testing.T) {
	pool := testPool(t)
	var workers Workers
	if err := Register(&workers, func(ctx context.Context, j *TypedJob[testArgs]) error {
		if j.Attempt == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, pool, &workers, Config{Metrics: NewMetrics()})
	ctx := context.Background()
	j, err := c.Enqueue(ctx, testArgs{}, EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stop, done := startClient(t, c)
	waitFor(t, func() bool { j, e := c.GetJob(ctx, j.ID); return e == nil && j.State == StateCompleted })
	stop()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	h := c.MetricsHandler()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	for _, s := range []string{`conveyor_job_outcomes_total{kind="test",outcome="completed",queue="default"} 1`, `conveyor_job_outcomes_total{kind="test",outcome="retryable",queue="default"} 1`, `conveyor_retries_total{kind="test",queue="default"} 1`, `conveyor_handler_duration_seconds_count{kind="test",queue="default"} 2`, `conveyor_queue_jobs{queue="default",state="completed"} 1`, `conveyor_queue_jobs{queue="default",state="running"} 0`} {
		if !strings.Contains(body, s) {
			t.Fatalf("missing %s in %s", s, body)
		}
	}
	// A failed database must fail the scrape, not erase durable counts.
	pool.Close()
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 500 {
		t.Fatalf("failed scrape=%d", w.Code)
	}
}
