# The model server. For a GPU, build with a CUDA wheel index, for example:
#   docker build -f infra/model.Dockerfile --build-arg TORCH_INDEX=https://download.pytorch.org/whl/cu126 .
FROM python:3.12-slim
ARG TORCH_INDEX=https://download.pytorch.org/whl/cpu

WORKDIR /app
COPY model/requirements.txt .
RUN pip install --no-cache-dir --index-url "$TORCH_INDEX" "torch>=2.6" \
    && pip install --no-cache-dir -r requirements.txt
COPY telemetry/ telemetry/
COPY model/ model/

# the downloaded models: mount a volume here to keep them
RUN useradd --uid 10001 --create-home app && mkdir /cache && chown app /cache
USER app
ENV HF_HOME=/cache HF_HUB_DISABLE_PROGRESS_BARS=1 HF_HUB_VERBOSITY=error PYTHONUNBUFFERED=1
EXPOSE 9000
CMD ["python", "-m", "model.server"]
