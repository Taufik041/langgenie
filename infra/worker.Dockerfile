FROM python:3.12-slim AS worker

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY worker/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY telemetry/ telemetry/
COPY worker/ worker/
RUN useradd --uid 10001 app
USER app
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "worker.main"]
