package conveyor

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

//go:embed dashboard/*
var dashboardFiles embed.FS

type dashboardData struct {
	Stats   []QueueStat
	Jobs    []Job
	Job     *Job
	Errors  []JobError
	Queue   string
	State   string
	Next    string
	CSRF    string
	Refresh string
}

// DashboardHandler serves the dashboard at /. Mount on a dedicated mux/host.
// Authentication belongs to the hosting application or reverse proxy.
func (c *Client) DashboardHandler() http.Handler {
	tmpl := template.Must(template.ParseFS(dashboardFiles, "dashboard/*.html"))
	token := fmt.Sprintf("%x", rand.Text())
	mux := http.NewServeMux()
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(dashboardFiles))))
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := contextWithDashboardTimeout(r)
		defer cancel()
		f := JobFilter{Queue: r.URL.Query().Get("queue"), State: State(r.URL.Query().Get("state"))}
		if raw := r.URL.Query().Get("before"); raw != "" {
			v, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || v < 1 {
				http.Error(w, "Invalid cursor", 400)
				return
			}
			f.BeforeID = v
		}
		if f.State != "" && !validState(f.State) {
			http.Error(w, "Invalid state", 400)
			return
		}
		jobs, err := c.ListJobs(ctx, f)
		if err != nil {
			dashboardError(w, err)
			return
		}
		stats, err := c.Stats(ctx)
		if err != nil {
			dashboardError(w, err)
			return
		}
		data := dashboardData{Stats: stats, Jobs: jobs, Queue: f.Queue, State: string(f.State), CSRF: token, Refresh: r.URL.RequestURI()}
		if len(jobs) == 50 {
			q := r.URL.Query()
			q.Set("before", strconv.FormatInt(jobs[len(jobs)-1].ID, 10))
			data.Next = "/?" + q.Encode()
		}
		renderDashboard(w, tmpl, data)
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := positiveID(r.PathValue("id"))
		if err != nil {
			http.Error(w, "Invalid job ID", 400)
			return
		}
		ctx, cancel := contextWithDashboardTimeout(r)
		defer cancel()
		job, err := c.GetJob(ctx, id)
		if err != nil {
			dashboardError(w, err)
			return
		}
		history, err := c.JobErrors(ctx, id)
		if err != nil {
			dashboardError(w, err)
			return
		}
		renderDashboard(w, tmpl, dashboardData{Job: job, Errors: history, CSRF: token, Refresh: r.URL.RequestURI()})
	})
	mux.HandleFunc("POST /jobs/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "Invalid form", 400)
			return
		}
		if subtle.ConstantTimeCompare([]byte(r.PostForm.Get("csrf")), []byte(token)) != 1 {
			http.Error(w, "Invalid CSRF token", 403)
			return
		}
		id, err := positiveID(r.PathValue("id"))
		if err != nil {
			http.Error(w, "Invalid job ID", 400)
			return
		}
		ctx, cancel := contextWithDashboardTimeout(r)
		defer cancel()
		switch r.PathValue("action") {
		case "retry":
			_, err = c.Retry(ctx, id)
		case "cancel":
			_, err = c.Cancel(ctx, id)
		case "discard":
			_, err = c.Discard(ctx, id)
		default:
			http.NotFound(w, r)
			return
		}
		if err != nil {
			dashboardError(w, err)
			return
		}
		http.Redirect(w, r, "/jobs/"+strconv.FormatInt(id, 10), http.StatusSeeOther)
	})
	protected := http.NewCrossOriginProtection().Handler(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'")
		protected.ServeHTTP(w, r)
	})
}

func positiveID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, errors.New("invalid ID")
	}
	return id, nil
}
func dashboardError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		http.Error(w, "Job not found", 404)
	case errors.Is(err, ErrInvalidTransition):
		http.Error(w, "Action unavailable for this state or workflow job", 409)
	default:
		http.Error(w, "Database request failed", 503)
	}
}
func renderDashboard(w http.ResponseWriter, t *template.Template, d dashboardData) {
	var b strings.Builder
	if err := t.ExecuteTemplate(&b, "page.html", d); err != nil {
		http.Error(w, "Rendering failed", 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(b.String()))
}

// Keep database waits bounded even when hosted without server-level timeouts.
func contextWithDashboardTimeout(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 5*time.Second)
}
