// Package admin has the commands an operator runs: `gateway admin ...`.
package admin

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Taufik041/langgenie/gateway/internal/accounts"
	"github.com/Taufik041/langgenie/gateway/internal/credits"
	"github.com/Taufik041/langgenie/gateway/internal/jobs"
)

const Usage = `usage:
  gateway admin credit <email> <rupees>   add credit (a negative amount takes it away)
  gateway admin plan <email> <plan>       set the plan: starter or payg`

// Run carries out a command and returns what to tell the operator.
func Run(ctx context.Context, pool *pgxpool.Pool, args []string) (string, error) {
	if len(args) != 3 {
		return "", errors.New(Usage)
	}
	email, value := accounts.NormalizeEmail(args[1]), args[2]
	switch args[0] {
	case "credit":
		return credit(ctx, pool, email, value)
	case "plan":
		return plan(ctx, pool, email, value)
	}
	return "", errors.New(Usage)
}

// micro reads an amount in rupees exactly, without floating point.
func micro(rupees string) (int64, error) {
	r, ok := new(big.Rat).SetString(rupees)
	if !ok {
		return 0, fmt.Errorf("%q is not an amount in rupees", rupees)
	}
	r.Mul(r, big.NewRat(credits.Rupee, 1))
	if !r.IsInt() || r.Num().CmpAbs(big.NewInt(1e15)) > 0 || r.Sign() == 0 {
		return 0, fmt.Errorf("%q is not an amount that can be credited", rupees)
	}
	return r.Num().Int64(), nil
}

func rupees(micro int64) string { return big.NewRat(micro, credits.Rupee).FloatString(2) }

func credit(ctx context.Context, pool *pgxpool.Pool, email, value string) (string, error) {
	amount, err := micro(value)
	if err != nil {
		return "", err
	}
	workspaceID, err := workspaceOf(ctx, pool, email)
	if err != nil {
		return "", err
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return credits.Add(ctx, tx, workspaceID, "admin", amount)
	}); err != nil {
		return "", err
	}
	balance, err := credits.Balance(ctx, pool, workspaceID)
	return fmt.Sprintf("%s: added %s rupees, balance %s", email, rupees(amount), rupees(balance)), err
}

func plan(ctx context.Context, pool *pgxpool.Pool, email, name string) (string, error) {
	if _, ok := jobs.Plans[name]; !ok {
		return "", fmt.Errorf("no plan %q: use starter or payg", name)
	}
	workspaceID, err := workspaceOf(ctx, pool, email)
	if err != nil {
		return "", err
	}
	_, err = pool.Exec(ctx, `UPDATE workspaces SET plan = $2 WHERE id = $1`, workspaceID, name)
	return fmt.Sprintf("%s: now on %s", email, name), err
}

func workspaceOf(ctx context.Context, pool *pgxpool.Pool, email string) (string, error) {
	var id string
	err := pool.QueryRow(ctx, `SELECT workspace_id FROM users WHERE email = $1`, email).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("no user with email %s", email)
	}
	return id, err
}
