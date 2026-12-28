#!/usr/bin/env python3
"""Run the query of every dashboard panel, and list the panels that would show nothing.

Needs the local stack with its monitoring profile, and some traffic: run scripts/smoke.sh first.
    scripts/check_dashboards.py [Prometheus URL]
"""
import json
import math
import sys
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

PROMETHEUS = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:9092"
DASHBOARDS = Path(__file__).parent.parent / "deploy/monitoring/grafana/dashboards"
NEEDS_GPU = {"GPU memory", "vLLM cache in use"}
MINUTES = 30


def has_data(expr):
    expr = expr.replace("$__rate_interval", "1m").replace("$__range", f"{MINUTES}m")
    now = time.time()
    query = urlencode({"query": expr, "start": now - MINUTES * 60, "end": now, "step": 15})
    with urlopen(f"{PROMETHEUS}/api/v1/query_range?{query}", timeout=30) as r:
        series = json.load(r)["data"]["result"]
    return any(not math.isnan(float(v)) for s in series for _, v in s["values"])


empty = checked = 0
for path in sorted(DASHBOARDS.glob("*.json")):
    for panel in json.loads(path.read_text())["panels"]:
        if panel["type"] == "row":
            continue
        checked += 1
        if not any(has_data(t["expr"]) for t in panel["targets"]):
            excused = panel["title"] in NEEDS_GPU
            empty += not excused
            print(f"{path.stem}: {panel['title']} is empty" + (" (needs a GPU)" if excused else ""))
print(f"{checked} panels checked, {empty} empty that shouldn't be")
sys.exit(bool(empty))
