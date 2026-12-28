# Deploying langgenie

Two ways: Compose on one server, optionally with a GPU machine beside it, or Helm on Kubernetes.
Either way, first read "Licences" in the [README](../README.md#licences): the default translation
model is for non-commercial use only.

## What may be public

Only `/v1` on the gateway. Keep these private:

- **`/app/v1`**, the web server's API. `INTERNAL_TOKEN` guards it, but nothing outside should reach
  it at all. Give the web server the gateway's private address as `GATEWAY_URL`.
- **The ops ports**, 9090 and 9091. Metrics have no login.
- **Postgres, RabbitMQ and object storage.** Workers need the last two, clients neither.

The proxy in front needs room for 25 MB uploads and 120-second answers, and must not buffer event
streams. For nginx:

```nginx
location /v1/ {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    client_max_body_size 26m;
    proxy_read_timeout 130s;
    proxy_buffering off;
}
```

## Compose

```bash
cd deploy/compose
cp .env.example .env            # passwords, the token, the model
docker compose up -d --build
../../scripts/smoke.sh          # with INTERNAL_TOKEN set to the one in .env
```

The gateway listens on `127.0.0.1:8080`, for the proxy.

**With a separate GPU machine.** The worker and the model server need only RabbitMQ and the signed
audio URLs. The two machines need a private network between them, since neither connection is
encrypted.

- On the server: `COMPOSE_FILE=docker-compose.yml`, `PRIVATE_BIND` set to its private address, and
  `S3_SIGN_ENDPOINT=http://<private address>:9000`.
- On the GPU machine: `COMPOSE_FILE=docker-compose.worker.yml:docker-compose.gpu.yml`,
  `BUS_URL=amqp://langgenie:<password>@<private address>:5672/`, `TORCH_INDEX` set to a CUDA build,
  and the model settings.

**Back up** the Postgres volume. RabbitMQ and object storage hold only work in progress and recent
audio.

## Helm

The chart has the gateway, the worker and the model server. Postgres, RabbitMQ and object storage
are yours to provide. Build the images from `infra/`, push them to your registry, and create the
Secret:

```bash
kubectl create secret generic langgenie --from-env-file=secrets.env
# DATABASE_URL, BUS_URL, S3_ACCESS_KEY, S3_SECRET_KEY, INTERNAL_TOKEN, and HF_TOKEN if needed

helm install langgenie deploy/helm/langgenie \
  --set images.gateway=registry.example.com/langgenie-gateway \
  --set images.worker=registry.example.com/langgenie-worker \
  --set images.model=registry.example.com/langgenie-model \
  --set images.tag=1.0.0 \
  --set storage.endpoint=https://s3.example.com
```

`deploy/helm/langgenie/values.yaml` explains every value. The main choices:

- **`gateway.ingress`** routes only `/v1`. The proxy settings above become your ingress controller's
  annotations.
- **`worker.autoscaling`** scales workers on the number of waiting jobs, with
  [KEDA](https://keda.sh). A worker that is scaled away finishes its jobs first. KEDA reads
  `BUS_URL` from its own namespace, so give RabbitMQ's host with its namespace (`rabbitmq.default`),
  and keep the password to letters and digits.
- **`model`** stays at one replica. More workers don't make it faster; for that, use vLLM.

## vLLM

vLLM serves many requests at once on a GPU. Its published image leaves out the audio libraries, so
build one that has them:

```bash
docker build -t langgenie-vllm -f infra/vllm.Dockerfile infra
docker run --gpus all --ipc=host -p 8000:8000 langgenie-vllm <model>   # it needs shared memory
```

Then set `ASR_URL=http://<host>:8000/v1`. On Kubernetes with [KServe](https://kserve.github.io),
`vllm.enabled=true` and `vllm.image` do this, and the model server then loads only the translation
model. CI has no GPU and doesn't run vLLM, so try your model with `scripts/smoke.sh` first.

Two differences from the bundled server matter for Odia:

- **vLLM always gives Whisper a language token.** With none set, it detects one, and it can only pick
  a language Whisper has. A model tuned without a language token, like the default one, can then
  answer in another language or script. Use a model tuned with a token, and name it in `ASR_LANGUAGE`.
- **It doesn't retry a poor answer in a stream.** vLLM can redo an answer that looks wrong at a higher
  temperature, but not in a streamed one, and the worker asks for streams because only they say when
  an answer was cut off.

## Running it

```bash
gateway admin credit <email> <rupees>     # add credit
gateway admin plan <email> <plan>         # starter or payg
```

Run them in a gateway container: `docker compose exec gateway /gateway admin ...` or
`kubectl exec deploy/langgenie-gateway -- /gateway admin ...`.
