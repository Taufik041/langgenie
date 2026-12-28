// Package accounts has users, their workspaces and their sign-in sessions.
package accounts

import (
	"context"
	"errors"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Taufik041/langgenie/gateway/internal/credits"
	"github.com/Taufik041/langgenie/gateway/internal/ids"
)

const SessionLife = 7 * 24 * time.Hour

var (
	ErrEmailTaken = errors.New("an account with this email already exists")
	ErrBadLogin   = errors.New("incorrect email or password")
	ErrNoSession  = errors.New("no such session")
)

// InvalidError says what's wrong with a sign-up, in words for the person signing up.
type InvalidError string

func (e InvalidError) Error() string { return string(e) }

type User struct {
	ID          string
	WorkspaceID string
	Name        string
	Email       string
	Org         string // the workspace's name
	Plan        string
	CreatedAt   time.Time
}

type Signup struct{ Name, Email, Org, Password string }

func NormalizeEmail(email string) string { return strings.ToLower(strings.TrimSpace(email)) }

func (s *Signup) check() error {
	s.Name, s.Org, s.Email = strings.TrimSpace(s.Name), strings.TrimSpace(s.Org), NormalizeEmail(s.Email)
	if s.Name == "" || s.Email == "" || s.Password == "" {
		return InvalidError("Name, email and password are required.")
	}
	for _, v := range []string{s.Name, s.Org, s.Email} {
		if len(v) > 200 || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return InvalidError("Name, email and organisation must be at most 200 characters.")
		}
	}
	addr, err := mail.ParseAddress(s.Email)
	if err != nil || addr.Address != s.Email || !strings.Contains(s.Email[strings.LastIndex(s.Email, "@"):], ".") {
		return InvalidError("Enter a valid email address.")
	}
	if utf8.RuneCountInString(s.Password) < 8 {
		return InvalidError("Password must be at least 8 characters.")
	}
	if len(s.Password) > maxPassword {
		return InvalidError("Password is too long.")
	}
	return nil
}

// Create makes a user, their workspace and its starting credit, and signs them in.
func Create(ctx context.Context, pool *pgxpool.Pool, s Signup) (User, string, error) {
	if err := s.check(); err != nil {
		return User{}, "", err
	}
	hash, err := hashPassword(ctx, s.Password)
	if err != nil {
		return User{}, "", err
	}
	u := User{ID: ids.New("usr"), WorkspaceID: ids.New("ws"), Name: s.Name, Email: s.Email, Org: s.Org, Plan: "starter"}
	var token string
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO workspaces (id, name) VALUES ($1, $2)`, u.WorkspaceID, u.Org); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO users (id, workspace_id, name, email, password_hash)
			VALUES ($1, $2, $3, $4, $5) RETURNING created_at`,
			u.ID, u.WorkspaceID, u.Name, u.Email, hash).Scan(&u.CreatedAt); err != nil {
			return err
		}
		if err := credits.Add(ctx, tx, u.WorkspaceID, "signup", credits.SignupMicro); err != nil {
			return err
		}
		token, err = newSession(ctx, tx, u.ID)
		return err
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return User{}, "", ErrEmailTaken
	}
	return u, token, err
}

const selectUser = `SELECT u.id, u.workspace_id, u.name, u.email, w.name, w.plan, u.created_at
	FROM users u JOIN workspaces w ON w.id = u.workspace_id `

// Login checks a password and signs the user in.
func Login(ctx context.Context, pool *pgxpool.Pool, email, password string) (User, string, error) {
	email = NormalizeEmail(email)
	if len(password) > maxPassword || strings.ContainsRune(email, 0) || !utf8.ValidString(email) {
		return User{}, "", ErrBadLogin
	}
	var hash string
	err := pool.QueryRow(ctx, `SELECT password_hash FROM users WHERE email = $1`, email).Scan(&hash)
	unknown := errors.Is(err, pgx.ErrNoRows)
	if unknown {
		hash = dummyHash // do the same work, so the time taken doesn't say whether the email exists
	} else if err != nil {
		return User{}, "", err
	}
	ok, err := checkPassword(ctx, password, hash)
	if err != nil {
		return User{}, "", err
	}
	if !ok || unknown {
		return User{}, "", ErrBadLogin
	}
	rows, err := pool.Query(ctx, selectUser+`WHERE u.email = $1`, email)
	if err != nil {
		return User{}, "", err
	}
	u, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[User])
	if err != nil {
		return User{}, "", err
	}
	token, err := newSession(ctx, pool, u.ID)
	return u, token, err
}

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func newSession(ctx context.Context, db execer, userID string) (string, error) {
	token := ids.Secret("lgs_")
	_, err := db.Exec(ctx, `INSERT INTO sessions (token_hash, user_id, expires_at) VALUES ($1, $2, $3)`,
		ids.Hash(token), userID, time.Now().Add(SessionLife))
	return token, err
}

// BySession finds the signed-in user, or ErrNoSession.
func BySession(ctx context.Context, pool *pgxpool.Pool, token string) (User, error) {
	if token == "" {
		return User{}, ErrNoSession
	}
	rows, err := pool.Query(ctx, selectUser+`JOIN sessions s ON s.user_id = u.id
		WHERE s.token_hash = $1 AND s.expires_at > now()`, ids.Hash(token))
	if err != nil {
		return User{}, err
	}
	u, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[User])
	if errors.Is(err, pgx.ErrNoRows) {
		return User{}, ErrNoSession
	}
	return u, err
}

func Logout(ctx context.Context, pool *pgxpool.Pool, token string) error {
	_, err := pool.Exec(ctx, `DELETE FROM sessions WHERE token_hash = $1`, ids.Hash(token))
	return err
}
