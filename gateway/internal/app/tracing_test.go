package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/logs"
	"github.com/Taufik041/langgenie/gateway/internal/testenv"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

// One trace covers the request, the outbox, the bus, and the events a worker sends back.
func TestOneTraceFollowsTheJob(t *testing.T) {
	spans := tracetest.NewInMemoryExporter()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	e := testenv.New(t)
	base := e.Gateway()
	key := e.Key(base, e.Signup(base, "trace@example.com"))
	r := e.Speech(base+stt, key, audio, map[string]string{"async": "true"})
	id := r.Body["request_id"].(string)

	// be the worker: take the job with the trace it carries, and report in that trace
	received := make(chan context.Context, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go bus.Consume(ctx, e.Cfg.BusURL, bus.BatchQueue, func(ctx context.Context, body []byte) error {
		received <- ctx
		return nil
	})
	var worker context.Context
	select {
	case worker = <-received:
	case <-ctx.Done():
		t.Fatal("the job never arrived")
	}
	done, _ := json.Marshal(bus.Event{Version: bus.Version, JobID: id, Key: "done", Type: "job.done", Payload: json.RawMessage(
		`{"transcript": "secret words", "segments": [], "duration_ms": 1000, "model": "m", "revision": ""}`)})
	if err := e.PublishFrom(worker, bus.EventsQueue, done); err != nil {
		t.Fatal(err)
	}

	want := []string{"POST " + stt, "store audio", "publish job", "record event"}
	trace := tracing.ID(worker)
	for ctx.Err() == nil {
		names := map[string]bool{}
		for _, s := range spans.GetSpans() {
			if s.SpanContext.TraceID().String() == trace {
				names[s.Name] = true
			}
		}
		if missing := missingFrom(names, want); missing == "" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	names := map[string]bool{}
	for _, s := range spans.GetSpans() {
		if s.SpanContext.TraceID().String() == trace {
			names[s.Name] = true
			for _, a := range s.Attributes {
				if v := a.Value.Emit(); strings.Contains(v, "secret") || strings.Contains(v, "://") || strings.Contains(v, key) {
					t.Errorf("span %s has %s = %s", s.Name, a.Key, v)
				}
			}
		}
	}
	if missing := missingFrom(names, want); missing != "" || trace == "" {
		t.Errorf("trace %q has %v, without %s", trace, names, missing)
	}
}

func missingFrom(have map[string]bool, want []string) string {
	for _, w := range want {
		if !have[w] {
			return w
		}
	}
	return ""
}

func TestLogsNameTheirTrace(t *testing.T) {
	before := slog.Default()
	defer slog.SetDefault(before)
	var out bytes.Buffer
	logs.Setup(&out)
	const id = "4bf92f3577b34da6a3ce929d0e0e4736"
	slog.InfoContext(tracing.Resume(context.Background(), "00-"+id+"-00f067aa0ba902b7-01"), "job done", "job_id", "req_1")
	slog.Info("listening")
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var first, second map[string]any
	if json.Unmarshal([]byte(lines[0]), &first) != nil || json.Unmarshal([]byte(lines[1]), &second) != nil {
		t.Fatalf("not JSON: %s", out.String())
	}
	if first["trace_id"] != id || first["job_id"] != "req_1" {
		t.Errorf("got %v", first)
	}
	if _, ok := second["trace_id"]; ok {
		t.Errorf("got %v", second)
	}
}
