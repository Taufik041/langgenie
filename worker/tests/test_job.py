import asyncio
import json

import httpx
import numpy as np
import pytest

import telemetry
from worker import audio, job, models
from worker.config import Config
from worker.tests.schema import load, valid
from worker.tests.test_audio import quiet, tone

EVENT = load("event.schema.json")
JOB = load("examples/job.transcribe.json")
CASCADE = Config(bus_url="", asr_url="http://asr/v1", asr_model="me/whisper", mt_url="http://mt/v1", mt_model="me/nllb",
                 mt_source_lang="ory_Orya", mt_target_lang="eng_Latn")
DIRECT = Config(bus_url="", asr_url="http://asr/v1", asr_model="me/whisper", asr_revision="v2", asr_language="bn",
                translate_mode="direct")


def vllm(*parts, ending="stop"):
    """A streamed answer, framed as vLLM's speech endpoints frame it."""
    choices = [{"delta": {"content": p}} for p in parts] + [{"delta": {"content": ""}, "finish_reason": ending}]
    if ending is None:
        choices.pop()
    events = [json.dumps({"object": "transcription.chunk", "model": "me/whisper", "choices": [c]}, ensure_ascii=False)
              for c in choices]
    return stream(*events, "[DONE]")


def stream(*events):
    return httpx.Response(200, headers={"content-type": "text/event-stream; charset=utf-8"},
                          content="".join(f"data: {e}\n\n" for e in events).encode())


class World:
    """Storage and the model server, and everything the worker publishes."""

    def __init__(self, samples, answer=None, storage=200):
        self.audio = audio.to_wav(samples)
        self.answer = answer or (lambda path, s: {"text": f"t{s:.0f}", "truncated": False, "model": "me/whisper",
                                                   "revision": "r"})
        self.storage = storage
        self.calls, self.events, self.retries = [], [], []

    def respond(self, request):
        if request.url.path.startswith("/langgenie/audio/"):
            return httpx.Response(self.storage, content=self.audio)
        self.calls.append((request.url.path, request.content))
        if request.url.path == "/v1/text/translate":
            text = "EN " + json.loads(request.content)["text"]
            return httpx.Response(200, json={"text": text, "model": "me/nllb", "revision": "n"})
        answer = self.answer(request.url.path, (len(request.content) - 600) / 32_000)
        return answer if isinstance(answer, httpx.Response) else httpx.Response(200, json=answer)

    async def run(self, cfg=CASCADE, **fields):
        async def publish(e):
            assert valid(EVENT, e), e
            self.events.append(e)

        async def retry(j):
            self.retries.append(j)

        async with httpx.AsyncClient(transport=httpx.MockTransport(self.respond)) as http:
            await job.handle(http, cfg, {**JOB, **fields}, publish, retry)
        return [e["type"] for e in self.events], self.events[-1]["payload"]


async def test_transcribe_in_order_and_without_silence():
    world = World(np.concatenate([tone(9), quiet(9), tone(5)]))
    types, last = await world.run()
    assert types[:2] == ["job.started", "audio.ready"] and types[-1] == "job.done"
    chunks = [e["payload"] for e in world.events if e["type"] == "chunk.done"]
    assert len(chunks) == world.events[1]["payload"]["chunks"]
    assert len(world.calls) < len(chunks)  # the silent ones never reached the model
    spoken = sorted((c for c in chunks if c["text"]), key=lambda c: c["index"])
    assert last["segments"] == [{k: c[k] for k in ("start", "end", "text")} for c in spoken]
    assert last["transcript"] == " ".join(c["text"] for c in spoken)
    assert (last["duration_ms"], last["model"], last["revision"]) == (23_000, "me/whisper", "r")


async def test_silence_only():
    types, last = await World(quiet(3)).run()
    assert types[-1] == "job.done"
    assert (last["transcript"], last["segments"], last["model"]) == ("", [], "me/whisper")


async def test_translate_cascade_and_direct():
    world = World(tone(3))
    _, last = await world.run(task="translate")
    assert [path for path, _ in world.calls] == ["/v1/audio/transcriptions", "/v1/text/translate"]
    assert (last["transcript"], last["model"], last["revision"]) == ("EN t3", "me/whisper + me/nllb", "r + n")

    world = World(tone(3), lambda path, s: vllm(" hel", "lo"))
    _, last = await world.run(DIRECT, task="translate")
    assert [path for path, _ in world.calls] == ["/v1/audio/translations"]
    assert b'name="language"\r\n\r\nbn' in world.calls[0][1]
    assert (last["transcript"], last["model"], last["revision"]) == ("hello", "me/whisper", "v2")


async def test_a_chunk_the_model_has_no_room_for_is_split():
    world = World(tone(9), lambda path, s: {"text": f"{s:.0f}", "truncated": s > 5})
    _, last = await world.run()
    assert len(world.calls) >= 3
    assert sum(map(int, last["transcript"].split())) == pytest.approx(9, abs=1)
    assert [(s["start"], s["end"]) for s in last["segments"]] == [(0, 9)]


async def test_vllm_running_out_of_room_is_noticed():
    world = World(tone(9), lambda path, s: vllm(f"{s:.0f}", ending="length" if s > 5 else "stop"))
    _, last = await world.run()
    assert b'name="stream"\r\n\r\ntrue' in world.calls[0][1]
    assert len(world.calls) >= 3
    assert sum(map(int, last["transcript"].split())) == pytest.approx(9, abs=1)


async def test_a_stream_is_put_together_exactly():
    _, last = await World(tone(3), lambda path, s: vllm(" ନମ", "ସ୍କାର\u2028 data: [DONE]")).run()
    assert last["transcript"] == "ନମସ୍କାର\u2028 data: [DONE]"


@pytest.mark.parametrize("answer", [
    lambda: vllm("half an ans", ending=None), lambda: vllm("half", ending="abort"), lambda: stream(),
    lambda: stream('{"error": {"message": "engine died", "code": 500}}', "[DONE]")])
async def test_a_stream_that_breaks_off_is_retried(answer):
    world = World(tone(3), lambda path, s: answer())
    assert (await world.run())[0][-1] == "job.retrying"


async def test_a_server_that_cannot_say_if_it_was_cut_off_is_refused(capsys):
    types, last = await World(tone(3), lambda path, s: {"text": "maybe not all of it"}).run()
    assert types[-1] == "job.failed" and last["code"] == "inference_failed"
    out = capsys.readouterr().out
    assert "finish_reason" in out and "maybe" not in out


async def test_a_model_that_loops_does_not_split_forever():
    world = World(tone(9), lambda path, s: {"text": "x", "truncated": True})
    assert (await world.run())[0][-1] == "job.done"
    assert len(world.calls) < 16


@pytest.mark.parametrize("answer", [
    lambda path, s: httpx.Response(503), lambda path, s: httpx.Response(429), "down", "slow"])
async def test_temporary_errors_are_retried_then_given_up(answer):
    if isinstance(answer, str):
        error = {"down": httpx.ConnectError, "slow": httpx.ReadTimeout}[answer]

        def answer(path, s):
            raise error("http://asr/v1 is unhappy")
    world = World(tone(3), answer)
    types, last = await world.run(attempt=1)
    assert types[-1] == "job.retrying" and last["attempt"] == 2 and "http" not in last["reason"]
    assert world.retries == [{**JOB, "attempt": 1}]

    world = World(tone(3), answer)
    types, last = await world.run(attempt=5)
    assert types[-1] == "job.failed" and last["code"] == "inference_failed" and world.retries == []


async def test_other_model_errors_fail_at_once(capsys):
    world = World(tone(3), lambda path, s: httpx.Response(400, json={"detail": "no language 'or'"}))
    types, last = await world.run()
    assert types[-1] == "job.failed" and last["code"] == "inference_failed" and world.retries == []
    assert "no language" in capsys.readouterr().out and "language" not in last["message"]


async def test_bad_audio_fails_at_once():
    world = World(tone(1))
    world.audio = b"not audio"
    types, last = await world.run()
    assert types[-1] == "job.failed" and last["code"] == "invalid_audio" and world.retries == []


@pytest.mark.parametrize("status,ending", [(503, "job.retrying"), (403, "job.failed")])
async def test_storage_errors_never_show_the_url(capsys, status, ending):
    world = World(tone(1), storage=status)
    types, last = await world.run()
    assert types[-1] == ending
    assert "storage.example" not in capsys.readouterr().out + json.dumps(last)


async def test_one_failing_chunk_cancels_the_rest(monkeypatch):
    running = 0

    async def process(http, cfg, samples, task):
        nonlocal running
        running += 1
        try:
            if running == 2:
                raise job.Temporary("model_unavailable")
            await asyncio.sleep(30)
        finally:
            running -= 1

    monkeypatch.setattr(models, "process", process)
    async with asyncio.timeout(10):
        types, _ = await World(tone(40)).run()
    assert types[-1] == "job.retrying" and running == 0


async def test_the_model_server_learns_the_job_but_errors_never_quote_the_request():
    seen = {}

    def answer(request):
        seen.update(request.headers)
        return httpx.Response(422, json={"detail": [{"input": "secret words"}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as http:
        with telemetry.job("req_1"), pytest.raises(models.Permanent) as e:
            await models.translate_text(http, CASCADE, "secret words")
    assert seen["x-job-id"] == "req_1" and "secret" not in str(e.value)
