// Package events is the job event log. Every row is numbered within its job, and announced with
// NOTIFY in its own transaction.
package events

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const Channel = "langgenie_events" // the payload is "<job_id>:<seq>"

const (
	JobCreated    = "job.created"
	JobStarted    = "job.started"
	AudioReady    = "audio.ready"
	ChunkDone     = "chunk.done"
	JobRetrying   = "job.retrying"
	JobDone       = "job.done"
	JobFailed     = "job.failed"
	CreditCharged = "credit.charged"
)

type Event struct {
	Seq     int64
	TS      time.Time
	Type    string
	Payload json.RawMessage
}

// Append stores an event and reports whether it was new: a key the job already has is a no-op.
// The caller holds the job's row lock (or has just inserted the job), so seq can't collide.
func Append(ctx context.Context, tx pgx.Tx, jobID, key, typ string, payload any) (bool, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	var seq int64
	err = tx.QueryRow(ctx, `INSERT INTO job_events (job_id, seq, key, type, payload)
		VALUES ($1, (SELECT coalesce(max(seq), 0) + 1 FROM job_events WHERE job_id = $1), $2, $3, $4)
		ON CONFLICT (job_id, key) DO NOTHING RETURNING seq`, jobID, key, typ, body).Scan(&seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, err = tx.Exec(ctx, `SELECT pg_notify($1, $2 || ':' || $3::bigint)`, Channel, jobID, seq)
	return true, err
}

// Load returns the job's events after a seq, in order.
func Load(ctx context.Context, pool *pgxpool.Pool, jobID string, after int64) ([]Event, error) {
	rows, err := pool.Query(ctx, `SELECT seq, ts, type, payload FROM job_events
		WHERE job_id = $1 AND seq > $2 ORDER BY seq`, jobID, after)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Event])
}
