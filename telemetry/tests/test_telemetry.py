import json
import logging

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

import telemetry

TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT = f"00-{TRACE}-00f067aa0ba902b7-01"


@pytest.fixture
def spans(monkeypatch):
    exporter, provider = InMemorySpanExporter(), TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(trace, "get_tracer", provider.get_tracer)
    return exporter


def test_a_trace_continues_in_the_next_process(spans, capsys):
    with telemetry.job("req_1"), telemetry.span("run job", parent=PARENT, attempt=1):
        carried = telemetry.carry()
        telemetry.log("job done")
    line = json.loads(capsys.readouterr().out)
    assert (line["trace_id"], line["job_id"], line["msg"]) == (TRACE, "req_1", "job done")
    assert carried["traceparent"].split("-")[1] == TRACE and carried["traceparent"] != PARENT
    assert dict(spans.get_finished_spans()[0].attributes) == {"attempt": 1, "job_id": "req_1"}


def test_spans_never_hold_the_text_of_an_error(spans):
    with pytest.raises(ValueError), telemetry.span("model call"):
        raise ValueError("https://signed.example/secret")
    span = spans.get_finished_spans()[0]
    assert span.status.status_code.name == "ERROR" and "secret" not in span.to_json()


def test_off_without_a_trace(capsys):
    with telemetry.span("run job", parent=None):
        assert telemetry.carry() == {}
        telemetry.log("hello")
    assert "trace_id" not in json.loads(capsys.readouterr().out)


def test_libraries_log_the_same_way_and_without_error_texts(capsys, monkeypatch):
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", root.handlers)
    monkeypatch.setattr(root, "level", root.level)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    telemetry.setup("test")
    try:
        raise ValueError("https://signed.example/secret")
    except ValueError:
        logging.getLogger("some.library").exception("it broke")
    line = json.loads(capsys.readouterr().out)
    assert (line["msg"], line["level"], line["error"], line["logger"]) == (
        "it broke", "ERROR", "ValueError", "some.library")
    assert "secret" not in str(line)
