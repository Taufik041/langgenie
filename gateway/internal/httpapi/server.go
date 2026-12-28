// Package httpapi is the gateway's HTTP side: the public API under /v1, and the web app's private
// one under /app/v1.
package httpapi

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/live"
	"github.com/Taufik041/langgenie/gateway/internal/metrics"
	"github.com/Taufik041/langgenie/gateway/internal/storage"
)

type Server struct {
	Pool          *pgxpool.Pool
	Store         *storage.Store
	Hub           *live.Hub
	InternalToken string
	WaitTimeout   time.Duration
	Kick          func()          // a job is waiting in the outbox
	Draining      <-chan struct{} // closed at shutdown: event streams end, and clients reconnect elsewhere
}

func (s *Server) Handler() http.Handler {
	mux := routes{http.NewServeMux()}

	for _, m := range jobs.Models {
		mux.HandleFunc("POST "+m.Endpoint, s.withKey(s.speech(m.Endpoint)))
	}
	mux.HandleFunc("GET /v1/requests/{id}", s.withKey(s.getRequest))
	mux.HandleFunc("GET /v1/requests/{id}/events", s.withKey(s.streamEvents))

	mux.HandleFunc("POST /app/v1/signup", s.internal(s.signup))
	mux.HandleFunc("POST /app/v1/login", s.internal(s.login))
	mux.HandleFunc("POST /app/v1/logout", s.internal(s.logout))
	mux.HandleFunc("GET /app/v1/me", s.withSession(s.me))
	mux.HandleFunc("GET /app/v1/balance", s.withSession(s.balance))
	mux.HandleFunc("GET /app/v1/usage", s.withSession(s.usage))
	mux.HandleFunc("GET /app/v1/keys", s.withSession(s.listKeys))
	mux.HandleFunc("POST /app/v1/keys", s.withSession(s.createKey))
	mux.HandleFunc("DELETE /app/v1/keys/{id}", s.withSession(s.revokeKey))
	mux.HandleFunc("POST /app/v1/playground", s.withSession(s.playground))
	mux.HandleFunc("GET /app/v1/requests/{id}", s.withSession(s.getRequest))
	mux.HandleFunc("GET /app/v1/requests/{id}/events", s.withSession(s.streamEvents))

	s.health(mux.ServeMux)
	mux.ServeMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fail(w, http.StatusNotFound, "not_found", "No such endpoint.")
	})
	return observed(mux.ServeMux)
}

// routes is a mux whose routes are in the metrics before their first request.
type routes struct{ *http.ServeMux }

func (m routes) HandleFunc(pattern string, h http.HandlerFunc) {
	metrics.RequestSeconds.WithLabelValues(pattern, "200")
	m.ServeMux.HandleFunc(pattern, h)
}

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(body) // the client has gone; nothing to do
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func fail(w http.ResponseWriter, status int, code, message string) {
	respond(w, status, map[string]any{"error": errorBody{code, message}})
}

// unavailable answers for a dependency that is down. The cause is logged, not shown.
func unavailable(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() == nil { // otherwise the client left, which is no fault of ours
		slog.ErrorContext(r.Context(), "request failed", "route", r.Pattern, "error", err)
	}
	fail(w, http.StatusServiceUnavailable, "unavailable", "The service is temporarily unavailable. Safe to retry.")
}

type callerKey struct{}

// caller is who a request acts for.
type caller struct {
	workspaceID string
	keyID       *string // set for API keys
}

func withCaller(r *http.Request, c caller) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), callerKey{}, c))
}

func callerOf(r *http.Request) caller { return r.Context().Value(callerKey{}).(caller) }
