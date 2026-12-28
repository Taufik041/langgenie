// Package jobs moves a job from upload to result: it creates the job with its outbox row, applies
// what workers report, and charges for finished work.
package jobs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Taufik041/langgenie/gateway/internal/events"
)

const (
	Queued  = "queued"
	Running = "running"
	Done    = "done"
	Failed  = "failed"

	Deadline      = time.Hour
	BatchDeadline = 24 * time.Hour
)

// Failure codes a job can end with.
const (
	CodeInvalidAudio    = "invalid_audio"
	CodeAudioTooLong    = "audio_too_long"
	CodeInferenceFailed = "inference_failed"
	CodeTimeout         = "timeout"
)

var (
	ErrNotFound            = errors.New("no such job")
	ErrInsufficientCredits = errors.New("insufficient credits")
	ErrIdempotencyConflict = errors.New("idempotency key reused for a different request")
)

type Job struct {
	ID             string
	WorkspaceID    string
	Source         string
	ModelID        string
	WithTimestamps bool
	Batch          bool
	Status         string
	DurationMS     *int64
	Transcript     *string
	Segments       json.RawMessage
	ErrorCode      *string
	ErrorMessage   *string
	CreatedAt      time.Time
	FinishedAt     *time.Time
	RequestHash    []byte
}

const selectJob = `SELECT id, workspace_id, source, model, with_timestamps, batch, status, duration_ms,
	transcript, segments, error_code, error_message, created_at, finished_at, request_hash FROM jobs `

func (j Job) Finished() bool { return j.Status == Done || j.Status == Failed }

func (j Job) Model() Model {
	m, _ := FindModel(j.ModelID)
	return m
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func one(ctx context.Context, db querier, where string, args ...any) (Job, error) {
	rows, err := db.Query(ctx, selectJob+where, args...)
	if err != nil {
		return Job{}, err
	}
	j, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Job])
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return j, err
}

// Get returns a workspace's job. Another workspace's job is ErrNotFound.
func Get(ctx context.Context, pool *pgxpool.Pool, workspaceID, id string) (Job, error) {
	return one(ctx, pool, `WHERE id = $1 AND workspace_id = $2`, id, workspaceID)
}

type New struct {
	ID             string
	WorkspaceID    string
	KeyID          *string
	Source         string // "api" or "playground"
	Model          Model
	WithTimestamps bool
	Batch          bool
	AudioKey       string
	AudioBytes     int64
	IdempotencyKey *string
	RequestHash    []byte // of everything that makes two requests "the same"
}

// Replay returns the job an idempotency key already made: ErrNotFound if there is none, and
// ErrIdempotencyConflict if it was for a different request.
func Replay(ctx context.Context, db querier, n New) (Job, error) {
	if n.IdempotencyKey == nil {
		return Job{}, ErrNotFound
	}
	j, err := one(ctx, db, `WHERE workspace_id = $1 AND idempotency_key = $2`, n.WorkspaceID, *n.IdempotencyKey)
	if err == nil && !bytes.Equal(j.RequestHash, n.RequestHash) {
		return Job{}, ErrIdempotencyConflict
	}
	return j, err
}

// Create stores the job, its first event and its outbox row in one transaction, so a job always
// reaches the bus and a message always has a job. It reports false when the idempotency key
// returned an earlier job instead.
func Create(ctx context.Context, pool *pgxpool.Pool, n New) (Job, bool, error) {
	var job Job
	created := false
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		created = false
		ws, err := lockWorkspace(ctx, tx, n.WorkspaceID)
		if err != nil {
			return err
		}
		if job, err = Replay(ctx, tx, n); !errors.Is(err, ErrNotFound) {
			return err
		}
		if err := ws.admit(ctx, tx, n); err != nil {
			return err
		}
		deadline := Deadline
		if n.Batch {
			deadline = BatchDeadline
		}
		if _, err := tx.Exec(ctx, `INSERT INTO jobs (id, workspace_id, key_id, source, model, task, with_timestamps,
			batch, audio_key, audio_bytes, idempotency_key, request_hash, deadline_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now() + $13::interval)`,
			n.ID, n.WorkspaceID, n.KeyID, n.Source, n.Model.ID, n.Model.Task, n.WithTimestamps,
			n.Batch, n.AudioKey, n.AudioBytes, n.IdempotencyKey, n.RequestHash, deadline); err != nil {
			return err
		}
		if _, err := events.Append(ctx, tx, n.ID, "created", events.JobCreated, map[string]any{
			"model": n.Model.ID, "source": n.Source, "bytes": n.AudioBytes}); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO outbox (job_id) VALUES ($1)`, n.ID); err != nil {
			return err
		}
		job, err = one(ctx, tx, `WHERE id = $1`, n.ID)
		created = err == nil
		return err
	})
	return job, created && err == nil, err
}

type workspace struct {
	id           string
	plan         string
	balanceMicro int64
}

// lockWorkspace makes a workspace's new jobs take turns, so each one counts those before it.
func lockWorkspace(ctx context.Context, tx pgx.Tx, id string) (workspace, error) {
	ws := workspace{id: id}
	err := tx.QueryRow(ctx, `SELECT plan, balance_micro FROM workspaces WHERE id = $1 FOR UPDATE`, id).
		Scan(&ws.plan, &ws.balanceMicro)
	return ws, err
}

func (ws workspace) admit(ctx context.Context, tx pgx.Tx, n New) error {
	if ws.balanceMicro <= 0 {
		return ErrInsufficientCredits
	}
	return nil
}

// transition moves a job to a status only from one of allowedFrom, and reports whether it moved.
func transition(ctx context.Context, tx pgx.Tx, id, to string, allowedFrom ...string) (bool, error) {
	if slices.Contains(allowedFrom, Done) || slices.Contains(allowedFrom, Failed) {
		panic("a finished job never changes")
	}
	tag, err := tx.Exec(ctx, `UPDATE jobs SET status = $2,
		started_at = CASE WHEN $2 = 'running' THEN now() ELSE started_at END,
		finished_at = CASE WHEN $2 IN ('done', 'failed') THEN now() ELSE finished_at END
		WHERE id = $1 AND status = ANY($3)`, id, to, allowedFrom)
	return err == nil && tag.RowsAffected() == 1, err
}
