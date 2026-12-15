#!/usr/bin/env bash
set -euo pipefail

env_file="${ENV_FILE:-.env}"

env_value() {
  local key="$1"
  local value

  if [ -n "${!key:-}" ]; then
    printf '%s' "${!key}"
    return
  fi
  if [ -f "$env_file" ]; then
    value="$(awk -F= -v wanted="$key" '$1 == wanted {sub(/^[^=]*=/, ""); print; exit}' "$env_file")"
    printf '%s' "$value"
  fi
}

base_url="${EVENTRELAY_URL:-http://127.0.0.1:${RELAY_API_PORT:-8080}}"
secret="$(env_value DEMO_WEBHOOK_SECRET)"
secret="${secret:-demo-secret}"
admin_token="$(env_value ADMIN_TOKEN)"
admin_token="${admin_token:-admin-token-replace-me}"
body='{"demo":"event"}'
run_id="$(date +%s)-$$-$(openssl rand -hex 4)"

wait_http() {
  local url="$1"
  local timeout_seconds="${2:-60}"
  local i

  for i in $(seq 1 "$timeout_seconds"); do
    if curl -fsS "$url" >/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "Timed out waiting for $url" >&2
  return 1
}

wait_for_status() {
  local event_id="$1"
  local expected="$2"
  local timeout_seconds="${3:-60}"
  local i response status

  for i in $(seq 1 "$timeout_seconds"); do
    response="$(curl -fsS "$base_url/v1/admin/events/$event_id" \
      -H "Authorization: Bearer $admin_token" 2>/dev/null || true)"
    status="$(jq -r '.event.status // empty' <<<"$response" 2>/dev/null || true)"
    if [ "$status" = "$expected" ]; then
      return 0
    fi
    sleep 1
  done
  echo "Timed out waiting for event $event_id to reach $expected" >&2
  printf '%s\n' "$response" >&2
  return 1
}

wait_http "$base_url/health/ready" 60
wait_http "http://127.0.0.1:${RELAY_SINK_PORT:-8082}/stats" 60

send_demo() {
  local id="$1"
  local timestamp signature
  timestamp="$(date +%s)"
  signature="$(printf '%s.%s' "$timestamp" "$body" | openssl dgst -sha256 -hmac "$secret" -binary | xxd -p -c 256)"
  curl -fsS -X POST "$base_url/v1/webhooks/demo" \
    -H 'Content-Type: application/json' \
    -H "X-Webhook-Id: $id" \
    -H "X-Webhook-Timestamp: $timestamp" \
    -H "X-Webhook-Signature: v1=$signature" \
    --data "$body"
  echo
}

echo 'Scenario A: normal event'
response="$(send_demo "demo-${run_id}-a")"
echo "$response"
wait_for_status "$(jq -r '.event_id' <<<"$response")" processed

echo 'Scenario B: duplicate delivery'
id="demo-${run_id}-b"
response="$(send_demo "$id")"
echo "$response"
send_demo "$id"
send_demo "$id"
wait_for_status "$(jq -r '.event_id' <<<"$response")" processed

echo 'Scenario C: downstream fails twice, then succeeds.'
curl -fsS -X POST "http://127.0.0.1:${RELAY_SINK_PORT:-8082}/mode" -H 'Content-Type: application/json' -d '{"mode":"fail-first-2"}' >/dev/null
  id="demo-${run_id}-c"
  response="$(send_demo "$id")"
  event_id="$(printf '%s' "$response" | jq -r '.event_id')"
  wait_for_status "$event_id" processed 60
  stats="$(curl -fsS --get "http://127.0.0.1:${RELAY_SINK_PORT:-8082}/stats" --data-urlencode "idempotency_key=demo:$id")"
  echo "$stats"
  jq -e '.http_attempts == 3 and .unique_idempotency_keys == 1 and .successful_business_effects == 1' <<<"$stats" >/dev/null
  curl -fsS -X POST "http://127.0.0.1:${RELAY_SINK_PORT:-8082}/mode" -H 'Content-Type: application/json' -d '{"mode":""}' >/dev/null

echo 'Scenario D: permanent failure, then DLQ replay.'
curl -fsS -X POST "http://127.0.0.1:${RELAY_SINK_PORT:-8082}/mode" -H 'Content-Type: application/json' -d '{"mode":"always-400"}' >/dev/null
id="demo-${run_id}-d"
response="$(send_demo "$id")"
event_id="$(printf '%s' "$response" | jq -r '.event_id')"
wait_for_status "$event_id" dead_letter 30
curl -fsS -X POST "http://127.0.0.1:${RELAY_SINK_PORT:-8082}/mode" -H 'Content-Type: application/json' -d '{"mode":""}' >/dev/null
curl -fsS -X POST "$base_url/v1/admin/events/$event_id/replay" \
  -H "Authorization: Bearer $admin_token" \
  -H 'Content-Type: application/json' \
  -d '{"reason":"mock sink permanent failure was fixed"}'
echo
