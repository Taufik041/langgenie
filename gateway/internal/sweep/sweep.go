// Package sweep tidies up on a timer: jobs past their deadline, old audio, expired sessions. Every
// replica runs it. Each step is safe to run twice, so they needn't agree on who does it.
package sweep

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/limits"
)

const (
	every     = 30 * time.Second
	keepAudio = 24 * time.Hour
	batch     = 500 // rows a step handles at a time; the rest waits for the next sweep
)

type Store interface {
	Delete(ctx context.Context, key string) error
}

func Run(ctx context.Context, pool *pgxpool.Pool, store Store) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		if err := Once(ctx, pool, store); err != nil && ctx.Err() == nil {
			slog.Warn("the sweep failed; it runs again soon", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// Once does every step, also when an earlier one failed.
func Once(ctx context.Context, pool *pgxpool.Pool, store Store) error {
	return errors.Join(failOverdue(ctx, pool), deleteAudio(ctx, pool, store), forget(ctx, pool))
}

func failOverdue(ctx context.Context, pool *pgxpool.Pool) error {
	rows, err := pool.Query(ctx, `SELECT id FROM jobs
		WHERE status IN ('queued', 'running') AND deadline_at < now() LIMIT $1`, batch)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := jobs.Fail(ctx, pool, id, jobs.CodeTimeout, "The request was not finished in time."); err != nil {
			return err
		}
		slog.Warn("job past its deadline", "job_id", id)
	}
	return nil
}

func deleteAudio(ctx context.Context, pool *pgxpool.Pool, store Store) error {
	rows, err := pool.Query(ctx, `SELECT id, audio_key FROM jobs
		WHERE audio_deleted_at IS NULL AND finished_at < now() - $1::interval LIMIT $2`, keepAudio, batch)
	if err != nil {
		return err
	}
	old, err := pgx.CollectRows(rows, pgx.RowToStructByPos[struct{ ID, Key string }])
	if err != nil {
		return err
	}
	for _, job := range old {
		if err := store.Delete(ctx, job.Key); err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, `UPDATE jobs SET audio_deleted_at = now() WHERE id = $1`, job.ID); err != nil {
			return err
		}
	}
	return nil
}

func forget(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `DELETE FROM sessions WHERE expires_at < now()`)
	_, err2 := pool.Exec(ctx, `DELETE FROM auth_attempts WHERE at < now() - $1::interval`, limits.Window)
	return errors.Join(err, err2)
}
