package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Taufik041/langgenie/gateway/internal/metrics"
)

// Ops serves health and metrics on their own port, which stays inside the deployment.
func (s *Server) Ops() http.Handler {
	mux := http.NewServeMux()
	s.health(mux)
	mux.Handle("GET /metrics", promhttp.Handler())
	return mux
}

func (s *Server) health(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		respond(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", s.ready)
}

// ready needs Postgres only: with RabbitMQ down, jobs are still accepted and wait in the outbox.
func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	select {
	case <-s.Draining:
		fail(w, http.StatusServiceUnavailable, "stopping", "Shutting down.")
		return
	default:
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.Pool.Ping(ctx); err != nil {
		fail(w, http.StatusServiceUnavailable, "unavailable", "Postgres is unreachable.")
		return
	}
	respond(w, http.StatusOK, map[string]string{"status": "ready"})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// Unwrap lets http.ResponseController reach the connection, to flush and set deadlines.
func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// measured times every request except event streams, which last as long as their job.
func measured(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		began := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		if rec.Header().Get("Content-Type") == eventStream {
			return
		}
		metrics.RequestSeconds.WithLabelValues(r.Pattern, strconv.Itoa(rec.status)).Observe(time.Since(began).Seconds())
	})
}
