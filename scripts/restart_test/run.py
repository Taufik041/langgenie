#!/usr/bin/env python3
"""Restart RabbitMQ and Postgres while requests pour in, then check that no accepted job was lost
and none was charged twice. Exits 1 if any check fails.

    scripts/restart_test/run.py [--keep]

It runs in its own Compose project, with its own data, and removes both at the end. --keep leaves
them for a look.
"""
import json
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROJECT = "langgenie-restart-test"
# .env.example, not .env: the test doesn't depend on your settings
COMPOSE = ["docker", "compose", "-p", PROJECT, "--project-directory", str(ROOT),
           "--env-file", str(ROOT / ".env.example"),
           "-f", str(ROOT / "docker-compose.yml"),
           "-f", str(ROOT / "scripts/restart_test/compose.yml")]
TOKEN = "dev-internal-token"
WORKSPACES = 3
CALM = 8      # seconds of load before, between and after the restarts
FINISH = 180  # seconds the jobs get to finish after the load ends


def compose(*args):
    p = subprocess.run([*COMPOSE, *args], capture_output=True, text=True)
    if p.returncode:
        sys.exit(f"docker compose {' '.join(args)} failed:\n{p.stderr[-2000:]}")
    return p.stdout.strip()


def sql(query):
    return compose("exec", "-T", "postgres", "psql", "-U", "langgenie", "-v", "ON_ERROR_STOP=1", "-Atc", query)


def call(url, headers, body=None):
    """(status, answer). Status 0 is a request that got no answer at all."""
    try:
        with urllib.request.urlopen(urllib.request.Request(url, body, headers), timeout=150) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")
    except (OSError, ValueError):
        return 0, {}


def new_key(url):
    headers = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
    email = f"test-{secrets.token_hex(6)}@example.com"
    account = {"name": "Restart Test", "email": email, "org": "", "password": secrets.token_hex(12)}
    _, session = call(f"{url}/app/v1/signup", headers, json.dumps(account).encode())
    compose("exec", "-T", "gateway", "/gateway", "admin", "plan", email, "payg")  # room for more at once
    _, key = call(f"{url}/app/v1/keys", {**headers, "X-Session-Token": session["token"]}, b'{"name": "test"}')
    return key["secret"]


def upload(batch):
    """(headers, body) of a request with the sample recording."""
    part = '--x\r\nContent-Disposition: form-data; name="{}"\r\n\r\n'
    body = (part.format("async") + "true\r\n").encode() if batch else b""
    body += part.format('file"; filename="sample.mp3').encode() + (ROOT / "scripts/sample.mp3").read_bytes()
    return {"Content-Type": "multipart/form-data; boundary=x"}, body + b"\r\n--x--\r\n"


class Load:
    """Every workspace sends async requests, and waits for others, until told to stop."""

    def __init__(self, url, keys):
        self.url, self.stopping = url, threading.Event()
        self.accepted, self.refused, self.lock = set(), {}, threading.Lock()
        self.threads = [threading.Thread(target=self.send, args=(k, b)) for k in keys for b in (True, False)]
        for t in self.threads:
            t.start()

    def send(self, key, batch):
        headers, body = upload(batch)
        while not self.stopping.is_set():
            status, answer = call(f"{self.url}/v1/speech-to-text", {**headers, "api-subscription-key": key}, body)
            with self.lock:
                # a request_id means accepted, even with an error: the wait ended, not the job
                if "request_id" in answer:
                    self.accepted.add(answer["request_id"])
                else:
                    self.refused[status] = self.refused.get(status, 0) + 1
            time.sleep(0.25 if batch else 0 if status == 200 else 0.3)

    def stop(self):
        self.stopping.set()
        for t in self.threads:
            t.join()


def check(accepted):
    """What went wrong, as (what, how many). All zero is a pass."""
    ids = ",".join(f"'{i}'" for i in sorted(accepted))
    return [(what, int(sql(query))) for what, query in (
        ("accepted jobs that aren't in the database",
         f"SELECT {len(accepted)} - count(*) FROM jobs WHERE id IN ({ids})"),
        ("jobs that didn't succeed", "SELECT count(*) FROM jobs WHERE status <> 'done'"),
        ("finished jobs not charged exactly once",
         "SELECT count(*) FROM jobs j WHERE status = 'done' AND "
         "(SELECT count(*) FROM credit_ledger l WHERE l.job_id = j.id) <> 1"),
        ("balances that don't match their ledger",
         "SELECT count(*) FROM workspaces w WHERE balance_micro <> "
         "(SELECT coalesce(sum(amount_micro), 0) FROM credit_ledger l WHERE l.workspace_id = w.id)"),
    )]


def run():
    print("starting a stack for the test", flush=True)
    compose("up", "-d", "--build")
    url = "http://" + compose("port", "gateway", "8080")
    deadline = time.monotonic() + 90
    while call(f"{url}/readyz", {})[0] != 200:
        if time.monotonic() > deadline:
            sys.exit("the gateway never became ready")
        time.sleep(1)

    load = Load(url, [new_key(url) for _ in range(WORKSPACES)])
    try:
        for service in ("rabbitmq", "postgres"):
            time.sleep(CALM)
            print(f"{len(load.accepted)} jobs accepted; restarting {service}", flush=True)
            compose("restart", service)
        time.sleep(CALM)
    finally:
        load.stop()
    print(f"{len(load.accepted)} jobs accepted in all; refused, by status: {load.refused or 'none'}", flush=True)
    if not load.accepted:
        sys.exit("FAILED: no job was accepted, so nothing was tested")

    deadline = time.monotonic() + FINISH
    while sql("SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')") != "0":
        if time.monotonic() > deadline:
            break  # check() counts them
        time.sleep(2)
    return check(load.accepted)


def main():
    compose("down", "-v")  # an earlier run that was interrupted
    try:
        results = run()
    finally:
        if "--keep" not in sys.argv:
            compose("down", "-v", "-t", "20")
    for what, count in results:
        print(f"{'FAILED' if count else 'ok':6}  {what}: {count}")
    sys.exit(any(count for _, count in results))


if __name__ == "__main__":
    main()
