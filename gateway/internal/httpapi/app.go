package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Taufik041/langgenie/gateway/internal/accounts"
	"github.com/Taufik041/langgenie/gateway/internal/credits"
	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/keys"
	"github.com/Taufik041/langgenie/gateway/internal/limits"
)

func readJSON(w http.ResponseWriter, r *http.Request, into any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(into); err != nil {
		fail(w, http.StatusBadRequest, "invalid_request", "Request body must be JSON.")
		return false
	}
	return true
}

type userBody struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Email     string    `json:"email"`
	Org       string    `json:"org"`
	Plan      string    `json:"plan"`
	CreatedAt time.Time `json:"created_at"`
}

func userOf(u accounts.User) userBody {
	return userBody{u.ID, u.Name, u.Email, u.Org, u.Plan, u.CreatedAt.UTC()}
}

func signedIn(w http.ResponseWriter, status int, u accounts.User, token string) {
	respond(w, status, map[string]any{"token": token, "expires_in": int(accounts.SessionLife.Seconds()), "user": userOf(u)})
}

func (s *Server) signup(w http.ResponseWriter, r *http.Request) {
	var in struct{ Name, Email, Org, Password string }
	if !readJSON(w, r, &in) {
		return
	}
	if !s.attempt(w, r, "signup", in.Email) {
		return
	}
	u, token, err := accounts.Create(r.Context(), s.Pool, accounts.Signup(in))
	var invalid accounts.InvalidError
	switch {
	case errors.As(err, &invalid):
		fail(w, http.StatusBadRequest, "invalid_request", invalid.Error())
	case errors.Is(err, accounts.ErrEmailTaken):
		fail(w, http.StatusConflict, "email_taken", "An account with this email already exists.")
	case err != nil:
		unavailable(w, r, err)
	default:
		signedIn(w, http.StatusCreated, u, token)
	}
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var in struct{ Email, Password string }
	if !readJSON(w, r, &in) {
		return
	}
	if !s.attempt(w, r, "login", in.Email) {
		return
	}
	u, token, err := accounts.Login(r.Context(), s.Pool, in.Email, in.Password)
	switch {
	case errors.Is(err, accounts.ErrBadLogin):
		fail(w, http.StatusUnauthorized, "bad_login", "Incorrect email or password.")
	case err != nil:
		unavailable(w, r, err)
	default:
		signedIn(w, http.StatusOK, u, token)
	}
}

// attempt counts a login or signup, and answers 429 when there were too many. The web server says
// where the request came from.
func (s *Server) attempt(w http.ResponseWriter, r *http.Request, action, email string) bool {
	email = strings.ToValidUTF8(strings.ReplaceAll(accounts.NormalizeEmail(email), "\x00", ""), "")
	if len(email) > 200 {
		fail(w, http.StatusBadRequest, "invalid_request", "Enter a valid email address.")
		return false
	}
	ok, err := limits.Allow(r.Context(), s.Pool, action, email, r.Header.Get("X-Client-IP"))
	if err != nil {
		unavailable(w, r, err)
		return false
	}
	if !ok {
		fail(w, http.StatusTooManyRequests, "rate_limited", "Too many attempts. Wait 15 minutes and try again.")
	}
	return ok
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if err := accounts.Logout(r.Context(), s.Pool, r.Header.Get(sessionHeader)); err != nil {
		unavailable(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) me(w http.ResponseWriter, r *http.Request) {
	u, err := accounts.BySession(r.Context(), s.Pool, r.Header.Get(sessionHeader))
	if err != nil {
		unavailable(w, r, err)
		return
	}
	respond(w, http.StatusOK, userOf(u))
}

func (s *Server) balance(w http.ResponseWriter, r *http.Request) {
	micro, err := credits.Balance(r.Context(), s.Pool, callerOf(r).workspaceID)
	if err != nil {
		unavailable(w, r, err)
		return
	}
	respond(w, http.StatusOK, map[string]any{"balance_micro": micro})
}

func (s *Server) usage(w http.ResponseWriter, r *http.Request) {
	days, err := strconv.Atoi(r.URL.Query().Get("days"))
	if err != nil || days < 1 || days > 90 {
		fail(w, http.StatusBadRequest, "invalid_request", "`days` must be from 1 to 90.")
		return
	}
	u, err := jobs.LoadUsage(r.Context(), s.Pool, callerOf(r).workspaceID, days)
	if err != nil {
		unavailable(w, r, err)
		return
	}
	respond(w, http.StatusOK, u)
}

type keyBody struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at"`
	RevokedAt  *time.Time `json:"revoked_at"`
}

func (s *Server) listKeys(w http.ResponseWriter, r *http.Request) {
	list, err := keys.List(r.Context(), s.Pool, callerOf(r).workspaceID)
	if err != nil {
		unavailable(w, r, err)
		return
	}
	out := make([]keyBody, len(list))
	for i, k := range list {
		out[i] = keyBody(k)
	}
	respond(w, http.StatusOK, map[string]any{"keys": out})
}

func (s *Server) createKey(w http.ResponseWriter, r *http.Request) {
	var in struct{ Name string }
	if !readJSON(w, r, &in) {
		return
	}
	k, secret, err := keys.Create(r.Context(), s.Pool, callerOf(r).workspaceID, in.Name)
	switch {
	case errors.Is(err, keys.ErrTooMany):
		fail(w, http.StatusConflict, "too_many_keys", "You can have at most 10 active keys.")
	case err != nil:
		unavailable(w, r, err)
	default:
		respond(w, http.StatusCreated, map[string]any{"key": keyBody(k), "secret": secret})
	}
}

func (s *Server) revokeKey(w http.ResponseWriter, r *http.Request) {
	err := keys.Revoke(r.Context(), s.Pool, callerOf(r).workspaceID, r.PathValue("id"))
	switch {
	case errors.Is(err, keys.ErrNotFound):
		fail(w, http.StatusNotFound, "not_found", "No such key.")
	case err != nil:
		unavailable(w, r, err)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}
