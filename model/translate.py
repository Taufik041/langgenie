"""The translation model: NLLB, or another sequence-to-sequence model with the same interface."""
import re

import torch
from transformers import AutoModelForSeq2SeqLM, AutoTokenizer

from model.loading import DEVICE, DTYPE, revision_of
from model.speech import CannotDo

SENTENCE = re.compile(r"(?<=[।॥.?!])\s+")
MAX_TOKENS = 400


def sentences(text) -> list[str]:
    """NLLB was trained on single sentences, and drops some when it's given several."""
    return [s for s in SENTENCE.split(text.strip()) if s]


class Translator:
    def __init__(self, name, revision=None):
        self.name = name
        self.tokenizer = AutoTokenizer.from_pretrained(name, revision=revision)
        self.model = AutoModelForSeq2SeqLM.from_pretrained(name, revision=revision, dtype=DTYPE).to(DEVICE).eval()
        self.revision = revision_of(name, revision)

    def token(self, language) -> int:
        i = self.tokenizer.convert_tokens_to_ids(language)
        if i is None or i == self.tokenizer.unk_token_id:
            raise CannotDo(f"{self.name} has no language {language!r}.")
        return i

    @torch.inference_mode()
    def run(self, text, source, target) -> str:
        self.token(source)
        parts = sentences(text)
        if not parts:
            return ""
        self.tokenizer.src_lang = source
        batch = self.tokenizer(parts, return_tensors="pt", padding=True, truncation=True, max_length=MAX_TOKENS)
        ids = self.model.generate(**batch.to(DEVICE), forced_bos_token_id=self.token(target),
                                  max_new_tokens=MAX_TOKENS, use_cache=True)
        return " ".join(t.strip() for t in self.tokenizer.batch_decode(ids, skip_special_tokens=True)).strip()
