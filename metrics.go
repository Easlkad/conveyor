package conveyor

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics owns an isolated registry. Share it among clients in one process,
// and expose one endpoint per process. Counters reset on process restart.
type Metrics struct {
	registry *prometheus.Registry
	duration *prometheus.HistogramVec
	outcomes *prometheus.CounterVec
	retries  *prometheus.CounterVec
}

func NewMetrics() *Metrics {
	m := &Metrics{registry: prometheus.NewRegistry(),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "conveyor_handler_duration_seconds", Help: "Handler execution duration, including input decoding and lease supervision."}, []string{"queue", "kind"}),
		outcomes: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "conveyor_job_outcomes_total", Help: "Successfully persisted worker outcomes."}, []string{"queue", "kind", "outcome"}),
		retries:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "conveyor_retries_total", Help: "Claimed attempts after the initial attempt, including rescued and manual retries."}, []string{"queue", "kind"}),
	}
	m.registry.MustRegister(m.duration, m.outcomes, m.retries)
	return m
}

// MetricsHandler adds schema-wide queue counts at scrape time. Database failures
// fail the scrape instead of reporting a misleading empty queue. Queue gauges
// repeat across instances: aggregate with max, rather than sum.
func (c *Client) MetricsHandler() http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(&queueCollector{client: c, desc: prometheus.NewDesc("conveyor_queue_jobs", "Persisted jobs by queue and state.", []string{"queue", "state"}, nil)})
	gatherers := prometheus.Gatherers{registry}
	if c.config.Metrics != nil {
		gatherers = append(gatherers, c.config.Metrics.registry)
	}
	return promhttp.HandlerFor(gatherers, promhttp.HandlerOpts{Timeout: 6 * time.Second})
}

type queueCollector struct {
	client *Client
	desc   *prometheus.Desc
}

func (q *queueCollector) Describe(ch chan<- *prometheus.Desc) { ch <- q.desc }
func (q *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stats, err := q.client.Stats(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(q.desc, err)
		return
	}
	queues := map[string]map[State]int64{}
	for name := range q.client.config.Queues {
		queues[name] = map[State]int64{}
	}
	for _, s := range stats {
		if queues[s.Queue] == nil {
			queues[s.Queue] = map[State]int64{}
		}
		queues[s.Queue][s.State] = s.Count
	}
	for queue, counts := range queues {
		for _, state := range []State{StateScheduled, StateAvailable, StateRunning, StateRetryable, StateCompleted, StateCancelled, StateDiscarded} {
			ch <- prometheus.MustNewConstMetric(q.desc, prometheus.GaugeValue, float64(counts[state]), queue, string(state))
		}
	}
}
