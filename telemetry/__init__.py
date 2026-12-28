"""JSON logs and tracing, for the worker and the model server.

Neither holds a transcript, a key or a signed URL. Errors are named by their type, because their text
can quote any of them.
"""
import json
import logging
import os
import sys
import traceback
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime

from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

HEADER = "traceparent"
JOB_HEADER = "x-job-id"  # how the model server learns which job a request is for
_w3c = TraceContextTextMapPropagator()
_job_id = ContextVar("job_id", default="")


def log(msg, level="INFO", **fields):
    """One line of JSON, with the job and the trace it belongs to."""
    line = {"time": datetime.now(UTC).isoformat(), "level": level, "msg": msg, **fields}
    if _job_id.get():
        line.setdefault("job_id", _job_id.get())
    if trace_id := current_trace():
        line["trace_id"] = trace_id
    print(json.dumps(line, ensure_ascii=False, default=str), file=sys.stdout, flush=True)


class _Libraries(logging.Handler):
    """What libraries log, in the same form."""

    def emit(self, record):
        fields = {"logger": record.name}
        if record.exc_info and record.exc_info[0]:
            fields["error"] = record.exc_info[0].__name__
            fields["at"] = [f"{f.filename}:{f.lineno}" for f in traceback.extract_tb(record.exc_info[2])[-8:]]
        log(record.getMessage(), record.levelname, **fields)


def setup(service):
    """Call once, at the start. Traces are recorded only if OTEL_EXPORTER_OTLP_ENDPOINT is set; the
    exporter and the sampler read the other standard OTEL_ variables."""
    root = logging.getLogger()
    root.handlers, root.level = [_Libraries()], logging.WARNING  # at INFO, HTTP clients log every URL
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource({"service.name": os.environ.get("OTEL_SERVICE_NAME") or service}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)


def flush():
    """Send the spans that are left. Call it at the end."""
    provider = trace.get_tracer_provider()
    if hasattr(provider, "shutdown"):
        provider.shutdown()


@contextmanager
def job(job_id):
    """Everything logged inside belongs to this job."""
    token = _job_id.set(job_id)
    try:
        yield
    finally:
        _job_id.reset(token)


@contextmanager
def span(name, kind=SpanKind.INTERNAL, parent=None, **attributes):
    """parent is what carry() returned in another process; without it, the current span is the parent."""
    if _job_id.get():
        attributes["job_id"] = _job_id.get()
    context = _w3c.extract({HEADER: parent}) if isinstance(parent, str) else None
    with trace.get_tracer("langgenie").start_as_current_span(
            name, context, kind, attributes, record_exception=False, set_status_on_exception=False) as current:
        try:
            yield current
        except Exception as e:
            current.set_attribute("error.type", type(e).__name__)
            current.set_status(StatusCode.ERROR)
            raise


def carry() -> dict:
    """Headers that continue the current trace in another process. Empty when there is none."""
    headers = {}
    _w3c.inject(headers)
    return headers


def headers() -> dict:
    """carry(), and the job, for the model server's logs."""
    return {**carry(), JOB_HEADER: _job_id.get()} if _job_id.get() else carry()


def current_trace() -> str:
    context = trace.get_current_span().get_span_context()
    return f"{context.trace_id:032x}" if context.is_valid else ""
