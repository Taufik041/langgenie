package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

const (
	outboxBatch = 50
	outboxPoll  = time.Second // for rows left by another replica, or by an outage
	urlGrace    = 5 * time.Minute
)

// Signer makes the URL a worker reads the audio from.
type Signer interface {
	SignedURL(ctx context.Context, key string, ttl time.Duration) (string, error)
}

// RunOutbox publishes jobs until ctx ends. Every replica runs one. kick wakes it as soon as this
// replica has created a job.
func RunOutbox(ctx context.Context, pool *pgxpool.Pool, signer Signer, busURL string, kick <-chan struct{}) {
	bus.Run(ctx, busURL, "outbox", func(ctx context.Context, ch *amqp.Channel) error {
		pub, err := bus.NewPublisher(ch)
		if err != nil {
			return err
		}
		tick := time.NewTicker(outboxPoll)
		defer tick.Stop()
		for {
			n, err := publishBatch(ctx, pool, signer, pub)
			if err != nil {
				return err
			}
			if n == outboxBatch {
				continue // there may be more
			}
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-kick:
			case <-tick.C:
			}
		}
	})
}

type outboxRow struct {
	ID             int64
	JobID          string
	Status         string
	Task           string
	WithTimestamps bool
	Batch          bool
	AudioKey       string
	Deadline       time.Time
	TraceContext   string
}

// publishBatch publishes some rows and deletes those the broker confirmed. SKIP LOCKED lets
// replicas share the work. A crash between the confirm and the commit publishes a job twice, which
// is allowed; losing one is not.
func publishBatch(ctx context.Context, pool *pgxpool.Pool, signer Signer, pub *bus.Publisher) (int, error) {
	n := 0
	var failed error
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT o.id, j.id, j.status, j.task, j.with_timestamps, j.batch, j.audio_key, j.deadline_at,
				o.trace_context
			FROM outbox o JOIN jobs j ON j.id = o.job_id ORDER BY o.id LIMIT $1 FOR UPDATE OF o SKIP LOCKED`, outboxBatch)
		if err != nil {
			return err
		}
		batch, err := pgx.CollectRows(rows, pgx.RowToStructByPos[outboxRow])
		if err != nil {
			return err
		}
		n = len(batch)
		var sent []int64
		for _, row := range batch {
			if failed = publishJob(ctx, signer, pub, row); failed != nil {
				break
			}
			sent = append(sent, row.ID)
		}
		if len(sent) == 0 {
			return nil
		}
		_, err = tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, sent)
		return err
	})
	return n, errors.Join(err, failed)
}

func publishJob(ctx context.Context, signer Signer, pub *bus.Publisher, row outboxRow) (err error) {
	if row.Status != Queued {
		return nil // it failed while waiting here: nothing to run
	}
	ctx, span := tracing.Start(tracing.Resume(ctx, row.TraceContext), "publish job", trace.SpanKindProducer,
		tracing.JobID(row.JobID))
	defer func() { tracing.End(span, err) }()
	// the URL is signed now rather than stored, and lasts as long as the job may
	url, err := signer.SignedURL(ctx, row.AudioKey, time.Until(row.Deadline)+urlGrace)
	if err != nil {
		return fmt.Errorf("sign: %w", err)
	}
	body, err := json.Marshal(bus.Job{Version: bus.Version, JobID: row.JobID, Attempt: 1, Task: row.Task,
		WithTimestamps: row.WithTimestamps, AudioURL: url})
	if err != nil {
		return err
	}
	queue := bus.JobsQueue
	if row.Batch {
		queue = bus.BatchQueue
	}
	return pub.Publish(ctx, queue, body)
}
