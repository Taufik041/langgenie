// Package limits slows down password guessing and mass sign-ups.
package limits

import (
	"context"
	"net/netip"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const Window = 15 * time.Minute

const (
	perEmail   = 10
	perAddress = 40 // an office shares one
)

// Allow counts an attempt at an action ("login", "signup") and reports whether it may go ahead.
// Attempts that are refused count too, so hammering doesn't pay. address may be empty.
func Allow(ctx context.Context, pool *pgxpool.Pool, action, email, address string) (bool, error) {
	ok, err := allow(ctx, pool, action+":email:"+email, perEmail)
	if err != nil || !ok {
		return false, err
	}
	network := networkOf(address)
	if network == "" {
		return true, nil
	}
	return allow(ctx, pool, action+":address:"+network, perAddress)
}

// networkOf groups IPv6 addresses by /64, since one customer usually has a whole one.
func networkOf(address string) string {
	ip, err := netip.ParseAddr(address)
	if err != nil {
		return ""
	}
	ip = ip.Unmap().WithZone("")
	if ip.Is4() {
		return ip.String()
	}
	prefix, _ := ip.Prefix(64)
	return prefix.String()
}

func allow(ctx context.Context, pool *pgxpool.Pool, bucket string, max int) (bool, error) {
	var n int
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// parallel attempts on one bucket take turns, so none slips past the count
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, bucket); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO auth_attempts (bucket) VALUES ($1)`, bucket); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT count(*) FROM auth_attempts
			WHERE bucket = $1 AND at > clock_timestamp() - $2::interval`, bucket, Window).Scan(&n)
	})
	return n <= max, err
}
