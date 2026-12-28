package metrics

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

func desc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc(name, help, labels, nil)
}

var (
	unfinished = desc("langgenie_jobs_unfinished", "Jobs that are queued or running.", "kind", "status")
	oldest     = desc("langgenie_oldest_queued_job_seconds", "How long the longest-waiting job has been queued.", "kind")
	outboxJobs = desc("langgenie_outbox_jobs", "Jobs that aren't on the bus yet.")
	outboxAge  = desc("langgenie_outbox_age_seconds", "Age of the oldest job that isn't on the bus yet.")
	postgresUp = desc("langgenie_postgres_up", "Whether this gateway can read Postgres.")
)

// Database reads the state of the jobs from Postgres at each scrape. Every replica reports the same
// numbers, so queries take their max, not their sum. With Postgres down there are none.
type Database struct{ Pool *pgxpool.Pool }

func (Database) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{unfinished, oldest, outboxJobs, outboxAge, postgresUp} {
		ch <- d
	}
}

type kindRow struct {
	Batch           bool
	Queued, Running int64
	Oldest          float64
}

func (d Database) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	kinds, waiting, age, err := d.read(ctx)
	if err != nil {
		gauge(postgresUp, 0)
		return
	}
	gauge(postgresUp, 1)
	gauge(outboxJobs, float64(waiting))
	gauge(outboxAge, age)
	for _, k := range kinds {
		gauge(unfinished, float64(k.Queued), Kind(k.Batch), "queued")
		gauge(unfinished, float64(k.Running), Kind(k.Batch), "running")
		gauge(oldest, k.Oldest, Kind(k.Batch))
	}
}

func (d Database) read(ctx context.Context) (kinds []kindRow, waiting int64, age float64, err error) {
	rows, err := d.Pool.Query(ctx, `SELECT k.batch, count(*) FILTER (WHERE status = 'queued'),
			count(*) FILTER (WHERE status = 'running'),
			coalesce(extract(epoch FROM clock_timestamp() - min(created_at) FILTER (WHERE status = 'queued')), 0)::float8
		FROM (VALUES (false), (true)) k (batch)
		LEFT JOIN jobs j ON j.batch = k.batch AND j.status IN ('queued', 'running') GROUP BY k.batch`)
	if err != nil {
		return nil, 0, 0, err
	}
	if kinds, err = pgx.CollectRows(rows, pgx.RowToStructByPos[kindRow]); err != nil {
		return nil, 0, 0, err
	}
	err = d.Pool.QueryRow(ctx, `SELECT count(*),
		coalesce(extract(epoch FROM clock_timestamp() - min(created_at)), 0)::float8 FROM outbox`).Scan(&waiting, &age)
	return kinds, waiting, age, err
}
