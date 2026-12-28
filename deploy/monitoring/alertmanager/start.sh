#!/bin/sh
# Alertmanager reads no environment variables, so choose the receiver here. The URL is a secret: it
# goes in a file, not in the configuration, which the UI shows.
set -eu
receiver=none url=
if [ -n "${ALERT_SLACK_URL:-}" ]; then
    receiver=slack url=$ALERT_SLACK_URL
elif [ -n "${ALERT_WEBHOOK_URL:-}" ]; then
    receiver=webhook url=$ALERT_WEBHOOK_URL
fi
umask 077
printf %s "$url" >/tmp/receiver_url
sed "s/^  receiver: none$/  receiver: $receiver/" /etc/alertmanager/alertmanager.yml >/tmp/alertmanager.yml
exec /bin/alertmanager --config.file=/tmp/alertmanager.yml --storage.path=/alertmanager --cluster.listen-address=
