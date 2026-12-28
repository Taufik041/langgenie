// Package metrics has the gateway's Prometheus metrics.
package metrics

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var seconds = []float64{.005, .025, .1, .25, .5, 1, 2.5, 5, 10, 20, 40, 80, 120, 300, 900, 3600}

var (
	RequestSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "langgenie_http_request_seconds",
		Help: "Time to answer a request, including the wait for a result.", Buckets: seconds}, []string{"route", "status"})
	QueueWaitSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "langgenie_job_queue_wait_seconds",
		Help: "Time from a job's creation until a worker first starts it.", Buckets: seconds}, []string{"kind"})
	JobSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "langgenie_job_seconds",
		Help: "Time from a job's creation until it is finished.", Buckets: seconds}, []string{"kind", "status"})
	Retries = promauto.NewCounter(prometheus.CounterOpts{Name: "langgenie_job_retries_total",
		Help: "Times a worker put a job back to try again later."})
)

// Kind is the label for interactive and async jobs, which wait in different queues.
func Kind(batch bool) string {
	if batch {
		return "batch"
	}
	return "interactive"
}

// WatchOutbox reports the age of the oldest unpublished job, read from Postgres at each scrape. It
// grows while RabbitMQ is down.
func WatchOutbox(pool *pgxpool.Pool) {
	prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "langgenie_outbox_age_seconds",
		Help: "Age of the oldest job that isn't on the bus yet; -1 when Postgres can't be read."}, func() float64 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var age float64
		err := pool.QueryRow(ctx, `SELECT coalesce(extract(epoch FROM clock_timestamp() - min(created_at)), 0)::float8
			FROM outbox`).Scan(&age)
		if err != nil {
			return -1
		}
		return age
	}))
}
