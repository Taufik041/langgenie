#!/usr/bin/env bash
# Sign up, make a key, send a recording, and print what comes back.
#   scripts/smoke.sh [audio file]
# GATEWAY_URL and INTERNAL_TOKEN say which gateway; the defaults are the local stack's.
set -euo pipefail
cd "$(dirname "$0")/.."

url=${GATEWAY_URL:-http://localhost:8080}
[ -n "${INTERNAL_TOKEN:-}" ] || INTERNAL_TOKEN=$(sed -n 's/^INTERNAL_TOKEN=//p' .env 2>/dev/null || true)
token=${INTERNAL_TOKEN:-dev-internal-token}
audio=${1:-scripts/sample.mp3}
deadline=$((SECONDS + ${SMOKE_TIMEOUT:-900})) # the first start downloads the models

field() { sed -nE 's/.*"'"$1"'": ?"(([^"\\]|\\.)*)".*/\1/p'; }
die() { echo "smoke: $*" >&2; exit 1; }
# headers go in through a file descriptor, to keep secrets out of the process list
call() { local headers=$1; shift; curl -sS -m 150 -H @<(printf '%b' "$headers") "$@"; }

until curl -fsS -m 5 -o /dev/null "$url/readyz" 2>/dev/null; do
    [ $SECONDS -lt $deadline ] || die "no gateway at $url"
    sleep 2
done

password=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
json='Content-Type: application/json'
answer=$(call "Authorization: Bearer $token\n$json\n" "$url/app/v1/signup" --data @- <<JSON
{"name": "Smoke Test", "email": "smoke-${password:0:12}@example.com", "org": "", "password": "$password"}
JSON
)
session=$(field token <<<"$answer")
[ -n "$session" ] || die "signup failed: $(field message <<<"$answer")"
echo "signed up"

secret=$(call "Authorization: Bearer $token\nX-Session-Token: $session\n$json\n" \
    "$url/app/v1/keys" --data '{"name": "smoke"}' | field secret)
[ -n "$secret" ] || die "no API key"
echo "made an API key"

# ask <endpoint>: send the audio and wait. A model that's still loading fails or times out: go again.
ask() {
    local answer id
    while :; do
        answer=$(call "api-subscription-key: $secret\n" "$url/v1/$1" -F "file=@$audio" || true)
        id=$(field request_id <<<"$answer")
        while [ "$(field code <<<"$answer")" = timeout ] || [[ "$(field status <<<"$answer")" =~ ^(queued|running)$ ]]; do
            [ $SECONDS -lt $deadline ] || die "$1: still waiting for $id"
            sleep 3
            answer=$(call "api-subscription-key: $secret\n" "$url/v1/requests/$id" || true)
        done
        text=$(field transcript <<<"$answer")
        [ -z "$text" ] || return 0
        case $(field code <<<"$answer") in
            inference_failed | rate_limited | unavailable) echo "$1: not ready yet, trying again" >&2 ;;
            *) die "$1: $(field message <<<"$answer")" ;;
        esac
        [ $SECONDS -lt $deadline ] || die "$1: the model never answered"
        sleep 5
    done
}

ask speech-to-text
echo "Odia:    $text"
ask speech-translate
echo "English: $text"
