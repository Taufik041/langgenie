import pytest

from worker import config

GOOD = {"BUS_URL": "amqp://x", "ASR_URL": "http://asr/v1/", "ASR_MODEL": "me/whisper", "TRANSLATE_MODE": "direct",
        "ASR_LANGUAGE": ""}


@pytest.fixture
def env(monkeypatch):
    def set_env(**extra):
        for name in ("ASR_REVISION", "MT_URL", "MT_MODEL", "MT_SOURCE_LANG", "MT_TARGET_LANG", "CHUNK_MAX_SECONDS"):
            monkeypatch.delenv(name, raising=False)
        for name, value in {**GOOD, **extra}.items():
            monkeypatch.setenv(name, value)
    return set_env


def test_reads_the_environment(env):
    env(CHUNK_MAX_SECONDS="28")
    c = config.from_env()
    assert (c.asr_url, c.asr_language, c.chunk_max_seconds) == ("http://asr/v1", "", 28)


@pytest.mark.parametrize("extra,says", [
    ({"ASR_MODEL": ""}, "ASR_MODEL"), ({"TRANSLATE_MODE": "cascade"}, "MT_MODEL"),
    ({"TRANSLATE_MODE": "magic"}, "magic"), ({"CHUNK_MAX_SECONDS": "45"}, "CHUNK_MAX_SECONDS")])
def test_refuses_settings_that_cannot_work(env, extra, says):
    env(**extra)
    with pytest.raises(SystemExit, match=says):
        config.from_env()
