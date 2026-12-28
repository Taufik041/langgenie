import io
import subprocess
import tempfile
import wave

import numpy as np
import pytest

from worker import audio
from worker.audio import RATE
from worker.errors import BadAudio


def tone(seconds, level=0.3, rate=RATE):
    t = np.arange(int(seconds * rate)) / rate
    return (np.sin(2 * np.pi * 440 * t) * level * 32767).astype(np.int16)


def quiet(seconds):
    return np.zeros(int(seconds * RATE), dtype=np.int16)


ENCODERS = {
    "wav": ["-c:a", "pcm_s24le", "-ar", "44100", "-ac", "2"],
    "mp3": ["-c:a", "libmp3lame", "-ar", "44100"],
    "m4a": ["-c:a", "aac", "-f", "ipod"],  # its index comes last, so it can't be read from a pipe
    "ogg": ["-c:a", "libopus"],
    "flac": ["-c:a", "flac"],
    "webm": ["-c:a", "libopus", "-f", "webm", "-live", "1"],  # like a browser's: no length, no index
}


@pytest.mark.parametrize("name", ENCODERS)
async def test_decodes_documented_formats(tmp_path, name):
    out = tmp_path / f"a.{name}"
    subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "wav", "-i", "pipe:0", *ENCODERS[name], str(out)],
                   input=audio.to_wav(tone(3)), check=True)
    with out.open("rb") as f:
        samples = await audio.decode(f)
    assert abs(len(samples) / RATE - 3) < 0.15
    # a 0.3 sine is 0.21 RMS, and ffmpeg makes it 0.15 when the test's wav goes to stereo
    assert 0.12 < audio.loudness(samples)[5:25].mean() < 0.25


@pytest.mark.parametrize("content", [
    b"", b"not audio", b"RIFF\x00\x00\x00\x00WAVE",
    b"#EXTM3U\n#EXT-X-TARGETDURATION:9\n#EXTINF:9,\nfile:///etc/passwd\n",
    b"ffconcat version 1.0\nfile '/etc/passwd'\n",
], ids=["empty", "text", "header only", "playlist", "concat"])
async def test_refuses_what_is_not_audio(tmp_path, content):
    path = tmp_path / "x"
    path.write_bytes(content)
    with path.open("rb") as f, pytest.raises(BadAudio) as e:
        await audio.decode(f)
    assert e.value.code == "invalid_audio"


async def test_length_limit(monkeypatch):
    monkeypatch.setattr(audio, "MAX_SECONDS", 3)
    for seconds, ok in ((3, True), (3.5, False)):
        with temp_file(audio.to_wav(tone(seconds))) as f:
            if ok:
                assert len(await audio.decode(f)) == 3 * RATE
            else:
                with pytest.raises(BadAudio) as e:
                    await audio.decode(f)
                assert e.value.code == "audio_too_long"


def temp_file(data):
    f = tempfile.TemporaryFile()
    f.write(data)
    f.flush()
    return f


async def test_a_decoder_that_hangs_is_stopped(monkeypatch):
    monkeypatch.setattr(audio, "DECODE_SECONDS", 0)
    with temp_file(audio.to_wav(tone(1))) as f, pytest.raises(BadAudio):
        await audio.decode(f)


def test_split_cuts_in_the_pause():
    samples = np.concatenate([tone(7.5), quiet(0.4), tone(8), quiet(0.4), tone(5)])
    chunks = audio.split(samples, 6, 10)
    cuts = [end / RATE for _, end in chunks[:-1]]
    assert len(cuts) == 2 and 7.5 <= cuts[0] <= 7.9 and 15.9 <= cuts[1] <= 16.3


@pytest.mark.parametrize("seconds", [0.5, 6, 10, 10.05, 11, 19.9, 20, 61.3])
def test_split_covers_everything_within_limits(seconds):
    samples = np.random.default_rng(1).integers(-9000, 9000, int(seconds * RATE)).astype(np.int16)
    chunks = audio.split(samples, 6, 10)
    assert chunks[0][0] == 0 and chunks[-1][1] == len(samples)
    assert all(a[1] == b[0] for a, b in zip(chunks, chunks[1:], strict=False))
    lengths = [(end - start) / RATE for start, end in chunks]
    assert max(lengths) <= 10
    assert all(n >= 6 for n in lengths[:-1])
    assert len(lengths) == 1 or lengths[-1] >= 0.9


def test_silence():
    assert audio.is_silent(quiet(2))
    assert audio.is_silent(tone(2, level=0.002))
    assert not audio.is_silent(tone(2, level=0.02))
    assert not audio.is_silent(np.concatenate([quiet(5), tone(0.2), quiet(5)]))  # one short word


def test_to_wav():
    samples = tone(0.5)
    with wave.open(io.BytesIO(audio.to_wav(samples))) as w:
        assert (w.getframerate(), w.getnchannels(), w.getsampwidth()) == (RATE, 1, 2)
        assert w.readframes(w.getnframes()) == samples.tobytes()
