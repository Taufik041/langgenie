#!/usr/bin/env bash
# Check the monitoring configuration, and test every alert.
set -euo pipefail
cd "$(dirname "$0")/../deploy/monitoring"

image() { sed -n "s|^ *image: \($1:.*\)|\1|p" compose.yml; }
run() { docker run --rm -v "$PWD/$1:/etc/check:ro" --entrypoint "$2" "$(image "$3")" "${@:4}"; }

run prometheus promtool prom/prometheus check config /etc/check/prometheus.yml
run prometheus promtool prom/prometheus test rules /etc/check/rules.test.yml
run alertmanager amtool prom/alertmanager check-config /etc/check/alertmanager.yml

# every alert has a test and a section in the runbook, where its link leads
for alert in $(sed -n 's/^ *- alert: //p' prometheus/rules.yml); do
    grep -q "alertname: $alert$" prometheus/rules.test.yml || { echo "$alert has no test" >&2; exit 1; }
    grep -q "^## $alert$" ../../docs/runbook.md || { echo "$alert isn't in docs/runbook.md" >&2; exit 1; }
    grep -q "runbook.md#${alert,,}$" prometheus/rules.yml || { echo "$alert has no link" >&2; exit 1; }
done
python3 -m json.tool grafana/dashboards/overview.json >/dev/null
python3 -m json.tool grafana/dashboards/pipeline.json >/dev/null
echo "monitoring: all good"
