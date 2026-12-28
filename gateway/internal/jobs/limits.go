package jobs

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Plan is what a workspace may do. The numbers are in the public docs.
type Plan struct {
	PerMinute  int
	Concurrent int
}

var Plans = map[string]Plan{
	"starter": {PerMinute: 60, Concurrent: 2},
	"payg":    {PerMinute: 300, Concurrent: 10},
}

const maxUnfinishedBatch = 100

// RateLimited is a refusal that says which limit was reached.
type RateLimited string

func (e RateLimited) Error() string { return string(e) }

type workspace struct {
	id           string
	plan         string
	balanceMicro int64
}

// lockWorkspace makes a workspace's new jobs take turns, so each one counts those before it.
func lockWorkspace(ctx context.Context, tx pgx.Tx, id string) (workspace, error) {
	return loadWorkspace(ctx, tx, id, "FOR NO KEY UPDATE")
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func loadWorkspace(ctx context.Context, db rowQuerier, id, lock string) (workspace, error) {
	ws := workspace{id: id}
	err := db.QueryRow(ctx, `SELECT plan, balance_micro FROM workspaces WHERE id = $1 `+lock, id).
		Scan(&ws.plan, &ws.balanceMicro)
	return ws, err
}

// Precheck refuses, before an upload is read and stored, what Create would refuse after it. Only
// Create's own check counts exactly.
func Precheck(ctx context.Context, pool *pgxpool.Pool, workspaceID string) error {
	ws, err := loadWorkspace(ctx, pool, workspaceID, "")
	if err != nil {
		return err
	}
	return ws.admit(ctx, pool, nil)
}

// admit decides whether the workspace may have another job. A nil batch is not known yet, so only
// the limits every job has are checked.
func (ws workspace) admit(ctx context.Context, db rowQuerier, batch *bool) error {
	if ws.balanceMicro <= 0 {
		return ErrInsufficientCredits
	}
	var lastMinute, atOnce, unfinishedBatch int
	err := db.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE created_at > clock_timestamp() - interval '1 minute'),
			count(*) FILTER (WHERE status IN ('queued', 'running') AND NOT batch),
			count(*) FILTER (WHERE status IN ('queued', 'running') AND batch)
		FROM jobs WHERE workspace_id = $1
			AND (created_at > clock_timestamp() - interval '1 minute' OR status IN ('queued', 'running'))`, ws.id).
		Scan(&lastMinute, &atOnce, &unfinishedBatch)
	if err != nil {
		return err
	}
	plan := Plans[ws.plan]
	switch {
	case lastMinute >= plan.PerMinute:
		return RateLimited(fmt.Sprintf("Your plan allows %d requests a minute. Back off and retry.", plan.PerMinute))
	case batch == nil:
		return nil
	case !*batch && atOnce >= plan.Concurrent:
		return RateLimited(fmt.Sprintf("Your plan allows %d requests at once. Wait for one to finish.", plan.Concurrent))
	case *batch && unfinishedBatch >= maxUnfinishedBatch:
		return RateLimited(fmt.Sprintf("At most %d async requests can be unfinished. Wait for some to finish.", maxUnfinishedBatch))
	}
	return nil
}
