import json

import pytest

from worker import bus
from worker.tests.schema import CONTRACTS, load, valid

EVENT, JOB = load("event.schema.json"), load("job.schema.json")
JOB_1 = load("examples/job.transcribe.json")
SEGMENT = {"start": 0.0, "end": 4.2, "text": "ନମସ୍କାର"}


def test_topology():
    want = load("topology.json")
    assert want["queues"] == bus.QUEUES
    assert want["fanout_exchanges"] == bus.RETRIES


@pytest.mark.parametrize("path", sorted((CONTRACTS / "examples").glob("job.*.json")), ids=lambda p: p.name)
def test_reads_example_jobs(path):
    assert valid(JOB, json.loads(path.read_text()))
    assert bus.parse_job(path.read_bytes()) == json.loads(path.read_text())


@pytest.mark.parametrize("event", [
    bus.started(JOB_1),
    bus.audio_ready(JOB_1, 4200, 1),
    bus.chunk_done(JOB_1, 0, SEGMENT),
    bus.retrying(JOB_1, "model_unavailable"),
    bus.done(JOB_1, "ନମସ୍କାର", [SEGMENT], 4200, "example/whisper-odia", "0a41e5d2"),
    bus.failed(JOB_1, "invalid_audio", "The file could not be decoded as audio."),
], ids=lambda e: e["type"])
def test_writes_the_example_events(event):
    assert valid(EVENT, event)
    assert event == load(f"examples/event.{event['type']}.json")


@pytest.mark.parametrize("body", [
    b"junk", b"[]", b"{}", json.dumps({**JOB_1, "version": 2}).encode(), json.dumps({**JOB_1, "task": "sing"}).encode(),
    json.dumps({**JOB_1, "audio_url": None}).encode()])
def test_refuses_other_messages(body):
    assert bus.parse_job(body) is None
