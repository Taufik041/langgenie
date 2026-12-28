import io
import json
import wave

import numpy as np
import pytest
from fastapi.testclient import TestClient

from model.loading import fingerprint
from model.server import create_app
from model.speech import CannotDo, Speech, clean
from model.translate import sentences


def wav(seconds=1.0, rate=16_000, channels=1):
    out = io.BytesIO()
    with wave.open(out, "wb") as w:
        w.setnchannels(channels)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(np.zeros(int(seconds * rate) * channels, dtype="<i2").tobytes())
    return out.getvalue()


class FakeSpeech:
    name, revision = "me/whisper", "abc"

    def run(self, samples, task, language):
        if language == "xx":
            raise CannotDo("no language 'xx'")
        return f"{task} {language} {len(samples)}", False


class FakeTranslator:
    name, revision = "me/nllb", "def"

    def run(self, text, source, target):
        return f"{source}>{target}: {text}"


@pytest.fixture
def client():
    with TestClient(create_app(lambda: (FakeSpeech(), FakeTranslator()))) as c:
        yield c


def post(client, path="transcriptions", audio=None, **fields):
    return client.post(f"/v1/audio/{path}", files={"file": ("a.wav", audio or wav())},
                       data={"model": "me/whisper", **fields})


def test_speech(client):
    assert post(client).json() == {"text": "transcribe None 16000", "truncated": False,
                                   "model": "me/whisper", "revision": "abc"}
    assert post(client, "translations", language="bn").json()["text"] == "translate bn 16000"


@pytest.mark.parametrize("audio", [b"junk", wav(rate=8000), wav(channels=2), wav(31), wav(0)])
def test_refuses_other_audio(client, audio):
    assert post(client, audio=audio).status_code == 400


def test_refuses_what_it_cannot_do(client):
    assert post(client, model="other").status_code == 404
    r = post(client, language="xx")
    assert (r.status_code, r.json()["detail"]) == (400, "no language 'xx'")


def test_translate(client):
    r = client.post("/v1/text/translate", json={"model": "me/nllb", "text": "ନମସ୍କାର",
                                                "source_lang": "ory_Orya", "target_lang": "eng_Latn"})
    assert r.json() == {"text": "ory_Orya>eng_Latn: ନମସ୍କାର", "model": "me/nllb", "revision": "def"}


def test_health(client):
    assert client.get("/health").json()["models"] == [{"id": "me/whisper", "revision": "abc"},
                                                      {"id": "me/nllb", "revision": "def"}]


def test_clean():
    assert clean("<|notimestamps|> ନମସ୍କାର<|endoftext|>") == "ନମସ୍କାର"
    assert clean("ନମ\ufffd") == "ନମ"


def test_sentences():
    assert sentences("ଏକ। ଦୁଇ? ତିନି") == ["ଏକ।", "ଦୁଇ?", "ତିନି"]
    assert sentences("  ") == []


def test_fingerprint_follows_the_weights(tmp_path):
    (tmp_path / "config.json").write_text("{}")
    (tmp_path / "model.safetensors").write_bytes(b"one")
    first = fingerprint(tmp_path)
    (tmp_path / "README.md").write_text("notes")
    assert fingerprint(tmp_path) == first
    (tmp_path / "model.safetensors").write_bytes(b"two")
    assert fingerprint(tmp_path) != first


def test_prompt_depends_on_the_generation_config():
    class Config:
        lang_to_id = {"<|bn|>": 1}

    speech = Speech.__new__(Speech)
    speech.name = "me/whisper"
    speech.model = type("M", (), {"generation_config": Config()})()
    assert speech.prompt("transcribe", None) == {"task": "transcribe"}
    assert speech.prompt("translate", "bn") == {"task": "translate", "language": "bn"}
    with pytest.raises(CannotDo):
        speech.prompt("transcribe", "or")

    speech.model.generation_config = object()  # an old fine-tune's: left alone, or refused
    assert speech.prompt("transcribe", None) == {}
    for task, language in (("transcribe", "bn"), ("translate", None)):
        with pytest.raises(CannotDo, match="ASR_BASE_MODEL"):
            speech.prompt(task, language)


def test_metrics_and_logs(client, capsys):
    client.post("/v1/audio/transcriptions", files={"file": ("a.wav", wav())}, data={"model": "me/whisper"},
                headers={"x-job-id": "req_1", "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"})
    line = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert (line["msg"], line["job_id"], line["trace_id"]) == ("answered", "req_1", "4bf92f3577b34da6a3ce929d0e0e4736")
    out = client.get("/metrics").text
    for want in ('langgenie_model_server_seconds_count{call="transcriptions",status="200"}',
                 'langgenie_model_server_loaded{kind="speech"} 1.0', "langgenie_model_server_waiting 0.0",
                 "langgenie_model_server_running 0.0"):
        assert want in out
