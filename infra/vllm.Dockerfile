# vLLM with the audio libraries its published image leaves out. Needs an NVIDIA GPU to run.
ARG VLLM_VERSION=v0.36.0
FROM vllm/vllm-openai:${VLLM_VERSION}
RUN uv pip install --system "vllm[audio]"
