package jobs

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Usage is what the dashboard shows. Durations and costs count finished jobs only: a failed one
// costs nothing.
type Usage struct {
	Requests   int64        `json:"requests"`
	DurationMS int64        `json:"duration_ms"`
	CostMicro  int64        `json:"cost_micro"`
	ByDay      []DayUsage   `json:"by_day"`   // UTC days, oldest first, none left out
	ByModel    []ModelUsage `json:"by_model"` // all time
	Recent     []RecentJob  `json:"recent"`
}

type DayUsage struct {
	Day        string `json:"day"`
	Requests   int64  `json:"requests"`
	DurationMS int64  `json:"duration_ms"`
}

type ModelUsage struct {
	Model      string `json:"model"`
	Requests   int64  `json:"requests"`
	DurationMS int64  `json:"duration_ms"`
	CostMicro  int64  `json:"cost_micro"`
}

type RecentJob struct {
	ID         string    `json:"id"`
	Model      string    `json:"model"`
	Source     string    `json:"source"`
	Status     string    `json:"status"`
	ErrorCode  *string   `json:"error_code"`
	DurationMS *int64    `json:"duration_ms"`
	CreatedAt  time.Time `json:"created_at"`
}

const recentJobs = 20

func LoadUsage(ctx context.Context, pool *pgxpool.Pool, workspaceID string, days int) (Usage, error) {
	var u Usage
	rows, err := pool.Query(ctx, `
		SELECT to_char(d, 'YYYY-MM-DD'), count(j.id), coalesce(sum(j.duration_ms) FILTER (WHERE j.status = 'done'), 0)::bigint
		FROM generate_series((now() AT TIME ZONE 'UTC')::date - ($2::int - 1), (now() AT TIME ZONE 'UTC')::date, '1 day') d
		LEFT JOIN jobs j ON j.workspace_id = $1
			AND j.created_at >= d AT TIME ZONE 'UTC' AND j.created_at < (d + interval '1 day') AT TIME ZONE 'UTC'
		GROUP BY d ORDER BY d`, workspaceID, days)
	if err != nil {
		return u, err
	}
	if u.ByDay, err = pgx.CollectRows(rows, pgx.RowToStructByPos[DayUsage]); err != nil {
		return u, err
	}
	rows, err = pool.Query(ctx, `
		SELECT j.model, count(*), coalesce(sum(j.duration_ms) FILTER (WHERE j.status = 'done'), 0)::bigint,
			coalesce(-sum(l.amount_micro), 0)::bigint
		FROM jobs j LEFT JOIN credit_ledger l ON l.job_id = j.id
		WHERE j.workspace_id = $1 GROUP BY j.model`, workspaceID)
	if err != nil {
		return u, err
	}
	used, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ModelUsage])
	if err != nil {
		return u, err
	}
	for _, m := range Models {
		row := ModelUsage{Model: m.ID}
		for _, x := range used {
			if x.Model == m.ID {
				row = x
			}
		}
		u.ByModel = append(u.ByModel, row)
		u.Requests += row.Requests
		u.DurationMS += row.DurationMS
		u.CostMicro += row.CostMicro
	}
	rows, err = pool.Query(ctx, `SELECT id, model, source, status, error_code, duration_ms, created_at
		FROM jobs WHERE workspace_id = $1 ORDER BY created_at DESC LIMIT $2`, workspaceID, recentJobs)
	if err != nil {
		return u, err
	}
	u.Recent, err = pgx.CollectRows(rows, pgx.RowToStructByPos[RecentJob])
	return u, err
}
