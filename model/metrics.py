"""The model server's Prometheus metrics. vLLM has its own, with other names."""
import sys

from prometheus_client import REGISTRY, Gauge, Histogram
from prometheus_client.core import GaugeMetricFamily

CALLS = {"/v1/audio/transcriptions": "transcriptions", "/v1/audio/translations": "translations",
         "/v1/text/translate": "translate"}
SECONDS = Histogram("langgenie_model_server_seconds", "Time to answer a request, including its wait.",
                    ["call", "status"], buckets=(.1, .25, .5, 1, 2.5, 5, 10, 20, 40, 80, 160, 300))
WAITING = Gauge("langgenie_model_server_waiting", "Requests waiting for the model to be free.")
RUNNING = Gauge("langgenie_model_server_running", "Requests the model is working on.")
LOADED = Gauge("langgenie_model_server_loaded", "Whether a model of this kind is loaded.", ["kind"])
for name in CALLS.values():  # so that a graph shows zero, not nothing, before the first request
    SECONDS.labels(name, 200)


class GPU:
    """Memory of the first GPU, by all processes. There are no series without one."""

    def collect(self):
        torch = sys.modules.get("torch")  # imported with the models
        if torch and torch.cuda.is_available():
            free, total = torch.cuda.mem_get_info()
            memory = GaugeMetricFamily("langgenie_model_server_gpu_memory_bytes", "GPU memory.", labels=["state"])
            memory.add_metric(["used"], total - free)
            memory.add_metric(["total"], total)
            yield memory


REGISTRY.register(GPU())
