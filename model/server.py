"""A small model server with an OpenAI-compatible speech API, for local use and small GPUs.

It loads only the models it is given: ASR_MODEL, and MT_MODEL for translating text. One request
runs at a time. For more, point ASR_URL at vLLM.
"""
import io
import os
import sys
import threading
import wave
from contextlib import asynccontextmanager

import numpy as np
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from pydantic import BaseModel

SAMPLE_RATE = 16_000
MAX_SECONDS = 30  # Whisper's window


def load():
    """(speech, translator) from the environment; either can be None."""
    from model.speech import Speech
    from model.translate import Translator

    env = {k: os.environ.get(k) or None for k in ("ASR_MODEL", "ASR_REVISION", "ASR_BASE_MODEL", "MT_MODEL")}
    speech = Speech(env["ASR_MODEL"], env["ASR_REVISION"], env["ASR_BASE_MODEL"]) if env["ASR_MODEL"] else None
    translator = Translator(env["MT_MODEL"]) if env["MT_MODEL"] else None
    for m in filter(None, (speech, translator)):
        print(f"[model] loaded {m.name} {m.revision}", flush=True)
    if not (speech or translator):
        sys.exit("[model] nothing to serve: set ASR_MODEL or MT_MODEL")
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
        yield

    app = FastAPI(title="langgenie model server", lifespan=lifespan)

    def pick(kind, name):
        m = models[kind]
        if m is None or m.name != name:
            raise HTTPException(404, f"{name} is not loaded")
        return m

    def run(m, *args, **kwargs):
        from model.speech import CannotDo
        try:
            with busy:
                return m.run(*args, **kwargs)
        except CannotDo as e:
            print(f"[model] {e}", flush=True)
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

    return app
