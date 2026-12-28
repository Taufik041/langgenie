"""The model client: an OpenAI-compatible speech API, and the model server's text translation."""
import json
import time
from dataclasses import dataclass

import httpx
from opentelemetry.trace import SpanKind

import telemetry
from worker import ops
from worker.audio import RATE, split, to_wav
from worker.errors import Permanent, Temporary

SHORTEST_SPLIT = 4  # seconds: below this, running out of room is the model looping, not dense speech


@dataclass(frozen=True)
class Output:
    text: str
    model: str
    revision: str


async def call(http, url, **request) -> dict:
    name, began, ok = url.rsplit("/", 1)[1], time.monotonic(), False
    try:
        with telemetry.span(name, SpanKind.CLIENT):
            body = await post(http, url, **request)
        ok = True
        return body
    finally:
        ops.MODEL_SECONDS.labels(name, ok).observe(time.monotonic() - began)


async def post(http, url, **request) -> dict:
    try:
        r = await http.post(url, headers=telemetry.headers(), **request)
    except httpx.TimeoutException:
        raise Temporary("model_timeout") from None
    except httpx.TransportError:
        raise Temporary("model_unavailable") from None
    if r.status_code == 429 or r.status_code >= 500:
        raise Temporary("model_unavailable")
    if r.status_code != 200:
        raise Permanent(f"the model server answered {r.status_code}: {explanation(r)}")
    try:
        streamed = r.headers.get("content-type", "").startswith("text/event-stream")
        body = read_stream(r.text) if streamed else r.json()
    except ValueError:
        body = None
    if not isinstance(body, dict) or not isinstance(body.get("text"), str):
        raise Permanent("the model server's answer has no text")
    return body


def explanation(r) -> str:
    """The server's own words for an error, for the log. Not the whole answer: an answer about an
    invalid request can quote the request, which for a translation is the transcript."""
    try:
        body = r.json()
        words = body.get("detail") or body.get("message") or body.get("error", {}).get("message")
    except (ValueError, AttributeError):
        return ""
    return words[:300] if isinstance(words, str) else ""


def read_stream(text) -> dict:
    """A streamed answer, put together. vLLM says why it stopped only in these: "length" when the
    model ran out of room. An answer that broke off, or was aborted, is no answer."""
    parts, endings = [], set()
    for line in text.split("\n"):  # not splitlines: that also cuts at characters JSON leaves as they are
        data = line.removeprefix("data:").strip()
        if data == line.strip() or data == "[DONE]":
            continue
        event = json.loads(data)
        if event.get("error"):
            raise Temporary("model_unavailable")
        for choice in event.get("choices", []):
            parts.append(choice.get("delta", {}).get("content") or "")
            endings.add(choice.get("finish_reason"))
    endings.discard(None)
    if not endings or endings - {"stop", "length"}:
        raise Temporary("model_unavailable")
    return {"text": "".join(parts), "truncated": "length" in endings}


async def speech(http, cfg, samples, endpoint) -> Output:
    """One chunk through the speech model. Whisper has a fixed number of tokens for its answer, and
    scripts it spells out in bytes, like Odia, can use them up before the chunk ends. When the
    server says so, the chunk is run again as two. A server that can't say is refused, because the
    text it cut off would be missing without a trace.

    stream is for vLLM, which only says so in a stream. The bundled server ignores it."""
    data = {"model": cfg.asr_model, "response_format": "json", "stream": "true"}
    if cfg.asr_language:
        data["language"] = cfg.asr_language
    body = await call(http, f"{cfg.asr_url}/audio/{endpoint}", data=data,
                      files={"file": ("chunk.wav", to_wav(samples), "audio/wav")})
    if "truncated" not in body:
        raise Permanent("the speech server doesn't say whether its answers are complete: it must send "
                        "finish_reason in a stream, as vLLM does, or truncated, as the bundled server does")
    out = Output(body["text"].replace("\x00", "").strip(), body.get("model") or cfg.asr_model,
                 body.get("revision") or cfg.asr_revision)
    seconds = len(samples) / RATE
    if not body["truncated"]:
        return out
    if seconds < SHORTEST_SPLIT:
        ops.CUT_OFF.labels("kept").inc()
        telemetry.log("the model filled its whole answer; keeping what it wrote", "WARNING", audio_seconds=seconds)
        return out
    ops.CUT_OFF.labels("split").inc()
    cut = split(samples, seconds * 0.35, seconds * 0.65)[0][1]
    parts = [await speech(http, cfg, half, endpoint) for half in (samples[:cut], samples[cut:])]
    return Output(join(p.text for p in parts), out.model, out.revision)


async def translate_text(http, cfg, text) -> Output:
    body = await call(http, f"{cfg.mt_url}/text/translate", json={
        "model": cfg.mt_model, "text": text, "source_lang": cfg.mt_source_lang, "target_lang": cfg.mt_target_lang})
    return Output(body["text"].replace("\x00", "").strip(), body.get("model") or cfg.mt_model,
                  body.get("revision") or "")


async def process(http, cfg, samples, task) -> Output:
    """One chunk's text for a task, and exactly which model or models produced it."""
    if task == "transcribe":
        return await speech(http, cfg, samples, "transcriptions")
    if cfg.translate_mode == "direct":
        return await speech(http, cfg, samples, "translations")
    heard = await speech(http, cfg, samples, "transcriptions")
    if not heard.text:
        return heard
    said = await translate_text(http, cfg, heard.text)
    return Output(said.text, f"{heard.model} + {said.model}", f"{heard.revision} + {said.revision}")


def join(texts) -> str:
    return " ".join(t for t in texts if t)
