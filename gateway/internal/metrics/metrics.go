// Package metrics has the gateway's Prometheus metrics. Labels have few, fixed values: never a job,
// a key, an email or a workspace.
package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/trace"

	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

var seconds = []float64{.005, .025, .1, .25, .5, 1, 2.5, 5, 10, 20, 40, 80, 120, 300, 900, 3600}

var (
	RequestSeconds = histogram("langgenie_http_request_seconds",
		"Time to answer a request, including the wait for a result. Event streams are not in it.", "route", "status")
	EventStreams = promauto.NewGauge(prometheus.GaugeOpts{Name: "langgenie_event_streams_open",
		Help: "Event streams being followed."})
	QueueWaitSeconds = histogram("langgenie_job_queue_wait_seconds",
		"Time from a job's creation until a worker first starts it.", "kind")
	JobSeconds = histogram("langgenie_job_seconds",
		"Time from a job's creation until it is finished.", "kind", "status")
	JobFailures = counters("langgenie_job_failures_total", "Failed jobs, by error code.", "code")
	Retries     = counter("langgenie_job_retries_total", "Times a worker put a job back to try again later.")
	DeadLetters = counter("langgenie_dead_letters_total", "Jobs the broker gave up on: they kept taking their worker down.")

	AudioSeconds  = counters("langgenie_audio_seconds_total", "Decoded audio of finished jobs.", "model")
	ChargedRupees = counters("langgenie_charged_rupees_total", "Credit charged, for graphs. The ledger is the record.", "model")

	QueueMessages  = gauges("langgenie_queue_messages", "Messages waiting in a queue, as the broker counts them.", "queue")
	QueueConsumers = gauges("langgenie_queue_consumers", "Consumers of a queue. For the job queues: workers taking jobs.",
		"queue")
)

func histogram(name, help string, labels ...string) *prometheus.HistogramVec {
	return promauto.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: seconds}, labels)
}

func counter(name, help string) prometheus.Counter {
	return promauto.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
}

func counters(name, help string, labels ...string) *prometheus.CounterVec {
	return promauto.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
}

func gauges(name, help string, labels ...string) *prometheus.GaugeVec {
	return promauto.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, labels)
}

// Series that exist from the start: a rate can't see the first event of one that appears with it.
func init() {
	for _, kind := range []string{Kind(false), Kind(true)} {
		QueueWaitSeconds.WithLabelValues(kind)
		for _, status := range []string{"done", "failed"} {
			JobSeconds.WithLabelValues(kind, status)
		}
	}
	for _, code := range failureCodes {
		JobFailures.WithLabelValues(code)
	}
}

// Kind is the label for interactive and async jobs, which wait in different queues.
func Kind(batch bool) string {
	if batch {
		return "batch"
	}
	return "interactive"
}

var failureCodes = []string{"invalid_audio", "audio_too_long", "inference_failed", "timeout", "other"}

// FailureCode keeps the label to the codes we know, whatever a worker sends.
func FailureCode(code string) string {
	for _, known := range failureCodes {
		if code == known {
			return code
		}
	}
	return "other"
}

// Observe records a time together with its trace, so a slow point on a graph leads to its trace.
func Observe(ctx context.Context, o prometheus.Observer, took time.Duration) {
	if id := tracing.ID(ctx); id != "" && trace.SpanFromContext(ctx).SpanContext().IsSampled() {
		o.(prometheus.ExemplarObserver).ObserveWithExemplar(took.Seconds(), prometheus.Labels{"trace_id": id})
		return
	}
	o.Observe(took.Seconds())
}
