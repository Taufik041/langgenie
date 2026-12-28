// Package tracing follows a job from its request through the outbox and the bus to its result. It
// is off, and costs nothing, unless OTEL_EXPORTER_OTLP_ENDPOINT is set.
//
// Spans carry job IDs, routes and sizes. Never errors' text, URLs, keys or transcripts.
package tracing

import (
	"cmp"
	"context"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const header = "traceparent"

var w3c = propagation.TraceContext{}

// Setup starts exporting, if an endpoint is set. The exporter and the sampler read the standard
// OTEL_ variables. Call the returned function at exit, to send what is left.
func Setup(ctx context.Context) (func(), error) {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func() {}, nil
	}
	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { slog.Warn("could not send traces", "error", err) }))
	name := cmp.Or(os.Getenv("OTEL_SERVICE_NAME"), "gateway")
	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", name))))
	otel.SetTracerProvider(provider)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = provider.Shutdown(ctx)
	}, nil
}

// Start begins a span. End it with End.
func Start(ctx context.Context, name string, kind trace.SpanKind, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer("langgenie").Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(attrs...))
}

// End ends a span, marking it if there was an error. The error's text stays out: it can quote data.
func End(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "")
	}
	span.End()
}

// JobID is the attribute that finds a job's traces.
func JobID(id string) attribute.KeyValue { return attribute.String("job_id", id) }

// Carry returns the current trace context as a string for a database row or a message header, or ""
// when there is none.
func Carry(ctx context.Context) string {
	c := propagation.MapCarrier{}
	w3c.Inject(ctx, c)
	return c[header]
}

// Resume continues the trace that Carry returned. Anything else is ignored.
func Resume(ctx context.Context, carried string) context.Context {
	return w3c.Extract(ctx, propagation.MapCarrier{header: carried})
}

// ID is the current trace's ID, or "".
func ID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return ""
}
