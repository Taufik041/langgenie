// Package keys has the workspace's API keys. A key is shown once and stored as a SHA-256.
package keys

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Taufik041/langgenie/gateway/internal/ids"
)

const (
	MaxActive   = 10
	maxName     = 60 // characters
	keyPrefix   = "lg_live_"
	shownPrefix = 12 // characters of the key kept in clear, to tell keys apart
)

var (
	ErrTooMany  = errors.New("too many active keys")
	ErrNotFound = errors.New("no such key")
)

type Key struct {
	ID         string
	Name       string
	Prefix     string
	CreatedAt  time.Time
	LastUsedAt *time.Time
	RevokedAt  *time.Time
}

func List(ctx context.Context, pool *pgxpool.Pool, workspaceID string) ([]Key, error) {
	rows, err := pool.Query(ctx, `SELECT id, name, prefix, created_at, last_used_at, revoked_at
		FROM api_keys WHERE workspace_id = $1 ORDER BY created_at DESC, id`, workspaceID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Key])
}

func cleanName(name string) string {
	name = strings.TrimSpace(strings.ToValidUTF8(strings.ReplaceAll(name, "\x00", ""), ""))
	if r := []rune(name); len(r) > maxName {
		name = string(r[:maxName])
	}
	if name == "" {
		return "Untitled key"
	}
	return name
}

// Create makes a key and returns it with its secret, which can't be read again.
func Create(ctx context.Context, pool *pgxpool.Pool, workspaceID, name string) (Key, string, error) {
	secret := ids.Secret(keyPrefix)
	k := Key{ID: ids.New("key"), Name: cleanName(name), Prefix: secret[:shownPrefix]}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// the lock makes parallel creates count one after the other
		if _, err := tx.Exec(ctx, `SELECT 1 FROM workspaces WHERE id = $1 FOR NO KEY UPDATE`, workspaceID); err != nil {
			return err
		}
		var active int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM api_keys WHERE workspace_id = $1 AND revoked_at IS NULL`,
			workspaceID).Scan(&active); err != nil {
			return err
		}
		if active >= MaxActive {
			return ErrTooMany
		}
		return tx.QueryRow(ctx, `INSERT INTO api_keys (id, workspace_id, name, prefix, hash)
			VALUES ($1, $2, $3, $4, $5) RETURNING created_at`,
			k.ID, workspaceID, k.Name, k.Prefix, ids.Hash(secret)).Scan(&k.CreatedAt)
	})
	return k, secret, err
}

// Revoke stops a key working at once: every request looks its key up.
func Revoke(ctx context.Context, pool *pgxpool.Pool, workspaceID, id string) error {
	tag, err := pool.Exec(ctx, `UPDATE api_keys SET revoked_at = coalesce(revoked_at, now())
		WHERE id = $1 AND workspace_id = $2`, id, workspaceID)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// Verify finds the active key with this secret, or ErrNotFound.
func Verify(ctx context.Context, pool *pgxpool.Pool, secret string) (keyID, workspaceID string, err error) {
	if !strings.HasPrefix(secret, keyPrefix) {
		return "", "", ErrNotFound
	}
	var lastUsed *time.Time
	err = pool.QueryRow(ctx, `SELECT id, workspace_id, last_used_at FROM api_keys
		WHERE hash = $1 AND revoked_at IS NULL`, ids.Hash(secret)).Scan(&keyID, &workspaceID, &lastUsed)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", ErrNotFound
	}
	if err != nil {
		return "", "", err
	}
	// to the minute is precise enough, and saves a write on every request
	if lastUsed == nil || time.Since(*lastUsed) > time.Minute {
		_, err = pool.Exec(ctx, `UPDATE api_keys SET last_used_at = now() WHERE id = $1`, keyID)
	}
	return keyID, workspaceID, err
}
