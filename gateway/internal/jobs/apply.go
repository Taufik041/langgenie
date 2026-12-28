package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/credits"
	"github.com/Taufik041/langgenie/gateway/internal/events"
	"github.com/Taufik041/langgenie/gateway/internal/metrics"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

type donePayload struct {
	Transcript string          `json:"transcript"`
	Segments   json.RawMessage `json:"segments"`
	DurationMS int64           `json:"duration_ms"`
	Model      string          `json:"model"`
	Revision   string          `json:"revision"`
}

type failedPayload struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type audioPayload struct {
	DurationMS int64 `json:"duration_ms"`
	Chunks     int   `json:"chunks"`
}

// HandleEvent applies one message from the events queue. It returns an error only when trying
// again could help; a message that can never be applied is logged (without its text) and dropped.
func HandleEvent(ctx context.Context, pool *pgxpool.Pool, body []byte) error {
	var ev bus.Event
	if err := json.Unmarshal(body, &ev); err != nil || ev.Version != bus.Version || ev.JobID == "" || ev.Key == "" {
		slog.WarnContext(ctx, "dropped an unreadable event", "bytes", len(body))
		return nil
	}
	if ev.Type != events.ChunkDone { // a long file has hundreds, and the worker's spans show them
		var span trace.Span
		ctx, span = tracing.Start(ctx, "record event", trace.SpanKindConsumer, tracing.JobID(ev.JobID),
			attribute.String("type", ev.Type))
		defer span.End()
	}
	before, err := apply(ctx, pool, ev)
	if err == nil && before != nil {
		observe(ctx, *before, ev.Type, ev.Payload)
	}
	if !unusable(err) {
		return err
	}
	slog.WarnContext(ctx, "unusable event", "job_id", ev.JobID, "type", ev.Type, "reason", reason(err))
	if ev.Type == events.JobDone || ev.Type == events.JobFailed {
		return Fail(ctx, pool, ev.JobID, CodeInferenceFailed, "The model returned an unusable result.")
	}
	return nil
}

type badEvent string

func (e badEvent) Error() string { return string(e) }

// unusable tells a bad message from a bad moment. Postgres reports values it can't store as class 22.
func unusable(err error) bool {
	var bad badEvent
	var pgErr *pgconn.PgError
	return errors.As(err, &bad) || (errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "22"))
}

// reason leaves out Postgres's detail, which can quote the transcript.
func reason(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "SQLSTATE " + pgErr.Code
	}
	return err.Error()
}

func parse(ev bus.Event, into any) error {
	if err := json.Unmarshal(ev.Payload, into); err != nil {
		return badEvent("payload doesn't match its type")
	}
	return nil
}

// observe counts and logs an event that changed a job. before is the job as it was.
func observe(ctx context.Context, before Job, typ string, payload json.RawMessage) {
	kind, age := metrics.Kind(before.Batch), time.Since(before.CreatedAt)
	switch typ {
	case events.JobStarted:
		if before.Status == Queued {
			metrics.Observe(ctx, metrics.QueueWaitSeconds.WithLabelValues(kind), age)
		}
	case events.JobRetrying:
		metrics.Retries.Inc()
	case events.JobDone:
		var p donePayload
		_ = json.Unmarshal(payload, &p) // finish has already read it
		metrics.Observe(ctx, metrics.JobSeconds.WithLabelValues(kind, Done), age)
		metrics.AudioSeconds.WithLabelValues(before.ModelID).Add(float64(p.DurationMS) / 1000)
		metrics.ChargedRupees.WithLabelValues(before.ModelID).Add(
			float64(credits.Price(p.DurationMS, before.Model().PerHourMicro)) / 1e6)
		slog.InfoContext(ctx, "job done", "job_id", before.ID, "seconds", age.Seconds(), "audio_ms", p.DurationMS)
	case events.JobFailed:
		var p failedPayload
		_ = json.Unmarshal(payload, &p)
		metrics.Observe(ctx, metrics.JobSeconds.WithLabelValues(kind, Failed), age)
		metrics.JobFailures.WithLabelValues(metrics.FailureCode(p.Code)).Inc()
		slog.WarnContext(ctx, "job failed", "job_id", before.ID, "seconds", age.Seconds(), "code", metrics.FailureCode(p.Code))
	}
}

// apply returns the job as it was before the event, or nil if the event changed nothing.
func apply(ctx context.Context, pool *pgxpool.Pool, ev bus.Event) (*Job, error) {
	var before *Job
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		job, err := lockUnfinished(ctx, tx, ev.JobID)
		if err != nil || job == nil {
			return err
		}
		// a payload that isn't an object still has to be refused before it is stored
		if len(ev.Payload) == 0 || ev.Payload[0] != '{' {
			return badEvent("payload isn't an object")
		}
		fresh, err := events.Append(ctx, tx, ev.JobID, ev.Key, ev.Type, ev.Payload)
		if err != nil || !fresh {
			return err
		}
		before = job
		switch ev.Type {
		case events.JobStarted:
			_, err := transition(ctx, tx, job.ID, Running, Queued)
			return err
		case events.AudioReady:
			var p audioPayload
			if err := parse(ev, &p); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE jobs SET duration_ms = $2 WHERE id = $1`, job.ID, p.DurationMS)
			return err
		case events.ChunkDone, events.JobRetrying:
			return nil
		case events.JobDone:
			return finish(ctx, tx, *job, ev)
		case events.JobFailed:
			var p failedPayload
			if err := parse(ev, &p); err != nil {
				return err
			}
			if p.Code == "" || p.Message == "" {
				return badEvent("a failure without a code or message")
			}
			return markFailed(ctx, tx, job.ID, p)
		}
		return badEvent(fmt.Sprintf("unknown type %q", ev.Type))
	})
	return before, err
}

// lockUnfinished holds the job's row for the transaction. It returns nil for a job that is finished
// (whatever arrives after that is dropped) or doesn't exist.
func lockUnfinished(ctx context.Context, tx pgx.Tx, id string) (*Job, error) {
	job, err := one(ctx, tx, `WHERE id = $1 FOR UPDATE`, id)
	if errors.Is(err, ErrNotFound) {
		slog.WarnContext(ctx, "dropped an event for an unknown job")
		return nil, nil
	}
	if err != nil || job.Finished() {
		return nil, err
	}
	return &job, nil
}

// finish stores the result, moves the job to done and charges for it, all or nothing.
func finish(ctx context.Context, tx pgx.Tx, job Job, ev bus.Event) error {
	var p donePayload
	if err := parse(ev, &p); err != nil {
		return err
	}
	if p.DurationMS <= 0 || p.Model == "" || len(p.Segments) == 0 || p.Segments[0] != '[' {
		return badEvent("an incomplete result")
	}
	moved, err := transition(ctx, tx, job.ID, Done, Queued, Running)
	if err != nil || !moved {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE jobs SET transcript = $2, segments = $3, duration_ms = $4,
		engine_model = $5, engine_revision = $6 WHERE id = $1`,
		job.ID, p.Transcript, p.Segments, p.DurationMS, p.Model, p.Revision); err != nil {
		return err
	}
	amount := credits.Price(p.DurationMS, job.Model().PerHourMicro)
	if err := credits.Charge(ctx, tx, job.WorkspaceID, job.ID, amount); err != nil {
		return err
	}
	_, err = events.Append(ctx, tx, job.ID, "charged", events.CreditCharged, map[string]any{"amount_micro": amount})
	return err
}

func markFailed(ctx context.Context, tx pgx.Tx, id string, p failedPayload) error {
	moved, err := transition(ctx, tx, id, Failed, Queued, Running)
	if err != nil || !moved {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE jobs SET error_code = $2, error_message = $3 WHERE id = $1`, id, p.Code, p.Message)
	return err
}

// Fail ends an unfinished job from the gateway's side.
func Fail(ctx context.Context, pool *pgxpool.Pool, id, code, message string) error {
	var before *Job
	p := failedPayload{Code: code, Message: message}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		job, err := lockUnfinished(ctx, tx, id)
		if err != nil || job == nil {
			return err
		}
		before = job
		if _, err := events.Append(ctx, tx, id, "failed", events.JobFailed, p); err != nil {
			return err
		}
		return markFailed(ctx, tx, id, p)
	})
	if err == nil && before != nil {
		payload, _ := json.Marshal(p)
		observe(ctx, *before, events.JobFailed, payload)
	}
	return err
}

// HandleDead fails a job whose message the broker gave up on: it kept taking its worker down.
func HandleDead(ctx context.Context, pool *pgxpool.Pool, body []byte) error {
	metrics.DeadLetters.Inc()
	var job bus.Job
	if err := json.Unmarshal(body, &job); err != nil || job.JobID == "" {
		slog.WarnContext(ctx, "dropped an unreadable dead letter", "bytes", len(body))
		return nil
	}
	slog.ErrorContext(ctx, "job dead-lettered: it kept taking its worker down", "job_id", job.JobID)
	return Fail(ctx, pool, job.JobID, CodeInferenceFailed, "The audio could not be processed.")
}
