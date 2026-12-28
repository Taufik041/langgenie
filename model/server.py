"""A small model server with an OpenAI-compatible speech API, for local use and small GPUs.

It loads only the models it is given: ASR_MODEL, and MT_MODEL for translating text. One request
runs at a time. For more, point ASR_URL at vLLM.
"""
import io
import os
import sys
import threading
import time
import wave
from contextlib import asynccontextmanager

import numpy as np
from fastapi import FastAPI, File, Form, HTTPException, Request, Response, UploadFile
from opentelemetry.trace import SpanKind
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel

import telemetry
from model import metrics

SAMPLE_RATE = 16_000
MAX_SECONDS = 30  # Whisper's window


def load():
    """(speech, translator) from the environment; either can be None."""
    from transformers.utils import logging as quiet

    from model.speech import Speech
    from model.translate import Translator

    quiet.set_verbosity_error()  # its hints about arguments, on every request
    quiet.disable_progress_bar()

    env = {k: os.environ.get(k) or None for k in ("ASR_MODEL", "ASR_REVISION", "ASR_BASE_MODEL", "MT_MODEL")}
    speech = Speech(env["ASR_MODEL"], env["ASR_REVISION"], env["ASR_BASE_MODEL"]) if env["ASR_MODEL"] else None
    translator = Translator(env["MT_MODEL"]) if env["MT_MODEL"] else None
    for m in filter(None, (speech, translator)):
        telemetry.log("model loaded", model=m.name, revision=m.revision)
    if not (speech or translator):
        sys.exit("nothing to serve: set ASR_MODEL or MT_MODEL")
    return speech, translator


def read_wav(data) -> np.ndarray:
    """16 kHz mono 16-bit WAV as floats. The worker has already converted whatever came in."""
    try:
        with wave.open(io.BytesIO(data)) as w:
            if (w.getframerate(), w.getnchannels(), w.getsampwidth()) != (SAMPLE_RATE, 1, 2):
                raise HTTPException(400, "send 16 kHz mono 16-bit WAV")
            samples = np.frombuffer(w.readframes(w.getnframes()), dtype="<i2")
    except (wave.Error, EOFError, ValueError):
        raise HTTPException(400, "send a WAV file") from None
    if not 0 < len(samples) <= MAX_SECONDS * SAMPLE_RATE:
        raise HTTPException(400, f"send up to {MAX_SECONDS} seconds of audio")
    return samples.astype(np.float32) / 32768


class TranslateRequest(BaseModel):
    model: str
    text: str
    source_lang: str
    target_lang: str


def create_app(load=load) -> FastAPI:
    models = {}
    busy = threading.Lock()  # one at a time: parallel runs on one device only slow each other down

    @asynccontextmanager
    async def lifespan(app):
        models["speech"], models["translator"] = load()
        for kind, m in models.items():
            metrics.LOADED.labels(kind).set(m is not None)
        yield
        telemetry.flush()

    # its own telemetry records the text of errors, which can quote what was said
    app = FastAPI(title="langgenie model server", lifespan=lifespan,
                  telemetry={"tracing": False, "metrics": False, "logs": False})

    @app.middleware("http")
    async def observed(request: Request, call_next):
        call = metrics.CALLS.get(request.url.path)
        if call is None:
            return await call_next(request)
        headers, began = request.headers, time.monotonic()
        status = 500  # what the client gets if this raises
        with (telemetry.job(headers.get(telemetry.JOB_HEADER, "")[:64]),
              telemetry.span(call, SpanKind.SERVER, headers.get(telemetry.HEADER))):
            try:
                response = await call_next(request)
                status = response.status_code
                return response
            finally:
                seconds = time.monotonic() - began
                metrics.SECONDS.labels(call, status).observe(seconds)
                telemetry.log("answered", call=call, status=status, seconds=round(seconds, 3))

    def pick(kind, name):
        m = models[kind]
        if m is None or m.name != name:
            raise HTTPException(404, f"{name} is not loaded")
        return m

    def run(m, *args, **kwargs):
        from model.speech import CannotDo
        try:
            with metrics.WAITING.track_inprogress(), telemetry.span("wait for the model"):
                busy.acquire()
            try:
                with metrics.RUNNING.track_inprogress(), telemetry.span("run the model", model=m.name):
                    return m.run(*args, **kwargs)
            finally:
                busy.release()
        except CannotDo as e:
            telemetry.log("refused", "WARNING", reason=str(e))
            raise HTTPException(400, str(e)) from None

    def speech(file, model, language, task):
        m = pick("speech", model)
        text, truncated = run(m, read_wav(file.file.read()), task=task, language=language or None)
        # the fields after text are ours: OpenAI clients ignore them
        return {"text": text, "truncated": truncated, "model": m.name, "revision": m.revision}

    # plain functions, not async: FastAPI runs them on threads, so /health answers during a run
    @app.post("/v1/audio/transcriptions")
    def transcriptions(file: UploadFile = File(), model: str = Form(), language: str = Form("")):
        return speech(file, model, language, "transcribe")

    @app.post("/v1/audio/translations")
    def translations(file: UploadFile = File(), model: str = Form(), language: str = Form("")):
        return speech(file, model, language, "translate")

    @app.post("/v1/text/translate")
    def translate(r: TranslateRequest):
        m = pick("translator", r.model)
        return {"text": run(m, r.text, r.source_lang, r.target_lang), "model": m.name, "revision": m.revision}

    @app.get("/health")
    async def health():
        return {"status": "ok", "models": [{"id": m.name, "revision": m.revision} for m in models.values() if m]}

    @app.get("/metrics")
    def prometheus():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def main():
    import uvicorn
    telemetry.setup("model")
    uvicorn.run(create_app(), host="0.0.0.0", port=9000, log_config=None, access_log=False)


if __name__ == "__main__":
    main()
