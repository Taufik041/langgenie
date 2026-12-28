import hashlib
from pathlib import Path

import torch
from transformers.utils import cached_file

DEVICE = "cuda" if torch.cuda.is_available() else "cpu"
DTYPE = torch.float16 if DEVICE == "cuda" else torch.float32


def fingerprint(folder) -> str:
    """A local folder has no commit, so its weights and config name it."""
    h = hashlib.sha256()
    for path in sorted(Path(folder).iterdir()):
        if path.name == "config.json" or path.suffix in (".safetensors", ".bin"):
            h.update(path.name.encode())
            with path.open("rb") as f:
                h.update(hashlib.file_digest(f, "sha256").digest())
    return "sha256:" + h.hexdigest()[:16]


def revision_of(name, revision=None) -> str:
    """The exact version that was loaded: the repo's commit, or a local folder's fingerprint."""
    if Path(name).is_dir():
        return fingerprint(name)
    # the cache keeps each commit's files in a folder named after it
    return Path(cached_file(name, "config.json", revision=revision)).parent.name
