"""The worker's settings, all from the environment. Which model runs is decided only here."""
import os
from dataclasses import dataclass


def _get(name, default=""):
    return os.environ.get(name) or default  # compose passes `X=` through as ""


@dataclass(frozen=True)
class Config:
    bus_url: str
    asr_url: str
    asr_model: str
    asr_revision: str = ""
    asr_language: str = ""
    translate_mode: str = "cascade"
    mt_url: str = ""
    mt_model: str = ""
    mt_source_lang: str = ""
    mt_target_lang: str = ""
    chunk_min_seconds: float = 6
    chunk_max_seconds: float = 10
    concurrency: int = 2        # jobs someone is waiting on, at once
    batch_concurrency: int = 1  # async jobs at once: separate, so they never hold up the others
    chunk_concurrency: int = 3  # chunks of one job sent to the model at once
    model_timeout: float = 300  # seconds for one model call
    ops_port: int = 9091        # health and metrics


def from_env() -> Config:
    c = Config(
        bus_url=_get("BUS_URL"),
        asr_url=_get("ASR_URL").rstrip("/"),
        asr_model=_get("ASR_MODEL"),
        asr_revision=_get("ASR_REVISION"),
        asr_language=_get("ASR_LANGUAGE"),
        translate_mode=_get("TRANSLATE_MODE", "cascade"),
        mt_url=_get("MT_URL").rstrip("/"),
        mt_model=_get("MT_MODEL"),
        mt_source_lang=_get("MT_SOURCE_LANG"),
        mt_target_lang=_get("MT_TARGET_LANG"),
        chunk_min_seconds=float(_get("CHUNK_MIN_SECONDS", Config.chunk_min_seconds)),
        chunk_max_seconds=float(_get("CHUNK_MAX_SECONDS", Config.chunk_max_seconds)),
        concurrency=int(_get("WORKER_CONCURRENCY", Config.concurrency)),
        batch_concurrency=int(_get("WORKER_BATCH_CONCURRENCY", Config.batch_concurrency)),
        chunk_concurrency=int(_get("CHUNK_CONCURRENCY", Config.chunk_concurrency)),
        model_timeout=float(_get("MODEL_TIMEOUT_SECONDS", Config.model_timeout)),
        ops_port=int(_get("OPS_PORT", Config.ops_port)),
    )
    check(c)
    return c


def check(c):
    needed = {"BUS_URL": c.bus_url, "ASR_URL": c.asr_url, "ASR_MODEL": c.asr_model}
    if c.translate_mode == "cascade":
        needed |= {"MT_URL": c.mt_url, "MT_MODEL": c.mt_model, "MT_SOURCE_LANG": c.mt_source_lang,
                   "MT_TARGET_LANG": c.mt_target_lang}
    elif c.translate_mode != "direct":
        raise SystemExit(f"[worker] TRANSLATE_MODE is {c.translate_mode!r}; expected cascade or direct")
    if missing := [name for name, value in needed.items() if not value]:
        raise SystemExit(f"[worker] not set: {', '.join(missing)}")
    if not 1 <= c.chunk_min_seconds < c.chunk_max_seconds <= 30:
        raise SystemExit("[worker] want 1 <= CHUNK_MIN_SECONDS < CHUNK_MAX_SECONDS <= 30")
    if min(c.concurrency, c.batch_concurrency, c.chunk_concurrency) < 1:
        raise SystemExit("[worker] the *_CONCURRENCY settings must be at least 1")
