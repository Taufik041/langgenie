"""The speech model: any Whisper-style Hugging Face repo or local folder."""
import re

import torch
from transformers import GenerationConfig, WhisperForConditionalGeneration, WhisperProcessor

from model.loading import DEVICE, DTYPE, revision_of

SAMPLE_RATE = 16_000
SPECIAL = re.compile(r"<\|[^|]*\|>")


class CannotDo(Exception):
    """The request needs something this model doesn't have. The message says what to change."""


def clean(text) -> str:
    # older fine-tunes don't mark every special token as special, so decoding leaves some in; and
    # output that ends mid-character has a replacement character at the end
    return SPECIAL.sub("", text).rstrip("\ufffd").strip()


class Speech:
    def __init__(self, name, revision=None, base=None):
        self.name = name
        self.processor = WhisperProcessor.from_pretrained(name, revision=revision)
        self.model = WhisperForConditionalGeneration.from_pretrained(name, revision=revision, dtype=DTYPE)
        self.model.to(DEVICE).eval()
        self.revision = revision_of(name, revision)
        if base:
            self.model.generation_config = GenerationConfig.from_pretrained(base)
        self.max_tokens = self.model.config.max_target_positions - 4  # the prompt takes up to 4

    def prompt(self, task, language) -> dict:
        """What to tell generate() about the task and language.

        A generation config that lists languages is a current one, and takes both. Older
        fine-tunes have none or an outdated one, and many were trained without a language token:
        left alone they transcribe as they were trained to, while naming a language, or letting
        Whisper detect one, makes them write another script.
        """
        config = self.model.generation_config
        if not getattr(config, "lang_to_id", None):
            if language or task == "translate":
                raise CannotDo(f"{self.name} has no current generation_config.json, so it can only transcribe "
                               "with no language set. Set ASR_BASE_MODEL to the model it was tuned from.")
            return {}
        if language and f"<|{language}|>" not in config.lang_to_id:
            raise CannotDo(f"{self.name} has no language {language!r}.")
        return {"task": task, **({"language": language} if language else {})}

    @torch.inference_mode()
    def run(self, samples, task="transcribe", language=None) -> tuple[str, bool]:
        """The text, and whether the model ran out of room before the end of the audio."""
        prompt = self.prompt(task, language)
        features = self.processor(samples, sampling_rate=SAMPLE_RATE, return_tensors="pt").input_features
        # use_cache: training switches it off, and fine-tunes are often saved that way
        ids = self.model.generate(features.to(DEVICE, DTYPE), max_new_tokens=self.max_tokens,
                                  use_cache=True, **prompt)[0]
        eos = self.model.config.eos_token_id
        truncated = len(ids) >= self.max_tokens and eos not in ids[-1:].tolist()
        return clean(self.processor.tokenizer.decode(ids, skip_special_tokens=True)), truncated
