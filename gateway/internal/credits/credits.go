// Package credits keeps each workspace's balance. Money is integer micro-rupees: one rupee is
// 1,000,000. Every change is a ledger row and a balance update in the caller's transaction.
package credits

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	Rupee       = 1_000_000
	SignupMicro = 500 * Rupee
	msPerHour   = 3_600_000
)

// Price of duration at an hourly rate, rounded half up.
func Price(durationMS, perHourMicro int64) int64 {
	return (durationMS*perHourMicro + msPerHour/2) / msPerHour
}

// Add puts an amount on the ledger and the balance.
func Add(ctx context.Context, tx pgx.Tx, workspaceID, kind string, amountMicro int64) error {
	return add(ctx, tx, workspaceID, kind, amountMicro, nil)
}

// Charge takes a job's price off the balance. The ledger's unique job_id makes a second charge for
// the same job an error, which rolls back the caller's transaction.
func Charge(ctx context.Context, tx pgx.Tx, workspaceID, jobID string, amountMicro int64) error {
	return add(ctx, tx, workspaceID, "charge", -amountMicro, &jobID)
}

func add(ctx context.Context, tx pgx.Tx, workspaceID, kind string, amountMicro int64, jobID *string) error {
	// the balance first: the ledger's foreign key takes a weak lock on the workspace, and two
	// transactions that both hold it and then want the row would wait for each other
	if _, err := tx.Exec(ctx, `UPDATE workspaces SET balance_micro = balance_micro + $2 WHERE id = $1`,
		workspaceID, amountMicro); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO credit_ledger (workspace_id, kind, amount_micro, job_id)
		VALUES ($1, $2, $3, $4)`, workspaceID, kind, amountMicro, jobID)
	return err
}

func Balance(ctx context.Context, pool *pgxpool.Pool, workspaceID string) (int64, error) {
	var micro int64
	err := pool.QueryRow(ctx, `SELECT balance_micro FROM workspaces WHERE id = $1`, workspaceID).Scan(&micro)
	return micro, err
}
