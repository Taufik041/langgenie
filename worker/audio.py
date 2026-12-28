"""From whatever was uploaded to chunks a speech model can take."""
import asyncio
import io
import wave
from contextlib import suppress

import numpy as np

from worker.errors import BadAudio, Temporary

RATE = 16_000
MAX_SECONDS = 30 * 60
DECODE_SECONDS = 120
FRAME = RATE // 10       # 100 ms
SILENCE = 10 ** (-50 / 20)  # -50 dBFS
FORMATS = "wav,mp3,mov,ogg,flac,matroska,webm"  # mov is ffmpeg's name for m4a and mp4

NOT_AUDIO = "The file could not be decoded as audio."


async def decode(file) -> np.ndarray:
    """An open file as 16 kHz mono samples.

    ffmpeg gets the file itself as stdin and reads it with fd:, which can seek: a phone's m4a has
    its index at the end, and can't be read from a pipe. The two whitelists keep a crafted file
    from making ffmpeg open other files or URLs.
    """
    file.seek(0)
    p = await asyncio.create_subprocess_exec(
        "ffmpeg", "-hide_banner", "-loglevel", "quiet", "-protocol_whitelist", "fd", "-format_whitelist", FORMATS,
        "-i", "fd:", "-map", "0:a:0", "-t", str(MAX_SECONDS + 1), "-ac", "1", "-ar", str(RATE),
        "-f", "s16le", "pipe:1",
        stdin=file, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    try:
        async with asyncio.timeout(DECODE_SECONDS):
            out, _ = await p.communicate()
    except TimeoutError:
        raise BadAudio("invalid_audio", NOT_AUDIO) from None
    finally:
        if p.returncode is None:
            with suppress(ProcessLookupError):
                p.kill()
            await p.wait()
    if p.returncode and p.returncode < 0:  # killed by a signal: out of memory, say
        raise Temporary("decoder_killed")
    samples = np.frombuffer(out[:len(out) // 2 * 2], dtype="<i2")
    # a damaged end still leaves the audio before it, so what came out counts, not the exit code
    if len(samples) < RATE // 100:
        raise BadAudio("invalid_audio", NOT_AUDIO)
    if len(samples) > MAX_SECONDS * RATE:
        raise BadAudio("audio_too_long", "Audio must be 30 minutes or shorter.")
    return samples


def loudness(samples) -> np.ndarray:
    """RMS of each 100 ms, from 0 to 1. The last frame may be shorter."""
    x = samples.astype(np.float64) / 32768
    starts = np.arange(0, len(x), FRAME)
    lengths = np.minimum(FRAME, len(x) - starts)
    return np.sqrt(np.add.reduceat(x * x, starts) / lengths)


def is_silent(samples) -> bool:
    return bool(loudness(samples).max() < SILENCE)


def split(samples, min_seconds, max_seconds) -> list[tuple[int, int]]:
    """(start, end) of each chunk, cut at the quietest point between min and max seconds."""
    shortest, longest = int(min_seconds * RATE), int(max_seconds * RATE)
    cuts, start = [], 0
    while len(samples) - start > longest:
        # leave at least a second for the last chunk: a sliver of a word is hard to transcribe
        latest = max(shortest + FRAME, min(longest, len(samples) - start - RATE))
        window = samples[start + shortest:start + latest]
        quietest = int(loudness(window).argmin()) * FRAME
        end = start + min(shortest + quietest + FRAME // 2, latest)
        cuts.append((start, end))
        start = end
    return [*cuts, (start, len(samples))]


def to_wav(samples) -> bytes:
    out = io.BytesIO()
    with wave.open(out, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(RATE)
        w.writeframes(samples.astype("<i2").tobytes())
    return out.getvalue()
