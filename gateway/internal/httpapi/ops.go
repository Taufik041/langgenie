package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/Taufik041/langgenie/gateway/internal/metrics"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

// Ops serves health and metrics on their own port, which stays inside the deployment.
func (s *Server) Ops() http.Handler {
	mux := http.NewServeMux()
	s.health(mux)
	// OpenMetrics is the format that carries exemplars: the trace of a slow request
	mux.Handle("GET /metrics", promhttp.HandlerFor(prometheus.DefaultGatherer, promhttp.HandlerOpts{EnableOpenMetrics: true}))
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

// observed traces and times every request except health checks. Event streams last as long as their
// job, so they are traced but not timed. A trace always starts here: callers can't choose its ID.
func observed(next *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, route := next.Handler(r)
		if route == "GET /healthz" || route == "GET /readyz" {
			next.ServeHTTP(w, r)
			return
		}
		name := route
		if name == "/" {
			name = "unknown route"
		}
		ctx, span := tracing.Start(r.Context(), name, trace.SpanKindServer, attribute.String("http.route", route))
		defer span.End()
		began := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r.WithContext(ctx))
		span.SetAttributes(attribute.Int("http.response.status_code", rec.status))
		if rec.status >= 500 {
			span.SetStatus(codes.Error, "")
		}
		if rec.Header().Get("Content-Type") != eventStream {
			metrics.Observe(ctx, metrics.RequestSeconds.WithLabelValues(route, strconv.Itoa(rec.status)), time.Since(began))
		}
	})
}
