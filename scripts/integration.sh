#!/usr/bin/env bash
set -euo pipefail

# The integration suite intentionally uses the Compose stack rather than a
# shared developer database. Every assertion uses a unique external event ID.
# Never inherit the caller's Compose project, env file or target addresses.
export ENV_FILE=.env.integration.example
export COMPOSE_PROJECT_NAME="eventrelay-test-$(openssl rand -hex 6)"
export RELAY_API_PORT=${RELAY_API_PORT:-19080}
export RELAY_HEALTH_PORT=${RELAY_HEALTH_PORT:-19081}
export RELAY_SINK_PORT=${RELAY_SINK_PORT:-19082}
export RELAY_WORKER_METRICS_PORT=${RELAY_WORKER_METRICS_PORT:-20091}
export RELAY_DISPATCHER_METRICS_PORT=${RELAY_DISPATCHER_METRICS_PORT:-20092}
base_url="http://127.0.0.1:$RELAY_API_PORT"
admin_token=admin-token-replace-me
secret=demo-secret
worker_metrics_url="http://127.0.0.1:$RELAY_WORKER_METRICS_PORT"
dispatcher_metrics_url="http://127.0.0.1:$RELAY_DISPATCHER_METRICS_PORT"
compose=(docker compose --env-file .env.integration.example -f docker-compose.yml -p "$COMPOSE_PROJECT_NAME")
run_dispatchers=()
remove_run_dispatchers() {
  local container
  if [[ ${#run_dispatchers[@]} -eq 0 ]]; then
    return 0
  fi
  for container in "${run_dispatchers[@]}"; do
    docker rm -f "$container" >/dev/null 2>&1 || true
  done
  run_dispatchers=()
}

cleanup() {
  local status=$?
  if [[ "$status" -ne 0 ]]; then
    "${compose[@]}" logs --no-color || true
  fi
  remove_run_dispatchers
  "${compose[@]}" down -v --remove-orphans || true
  exit "$status"
}
trap cleanup EXIT

fail() {
  echo "integration failure: $*" >&2
  return 1
}

wait_http() {
  local url="$1"
  local attempts="${2:-150}"
  for _ in $(seq 1 "$attempts"); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  fail "timed out waiting for $url"
}

ensure_recovery_services() {
  "${compose[@]}" up -d dispatcher worker >/dev/null
  if ! "${compose[@]}" ps --status running --services | grep -x 'dispatcher' >/dev/null; then
    fail 'dispatcher is not running after Redis recovery'
  fi
  if ! "${compose[@]}" ps --status running --services | grep -x 'worker' >/dev/null; then
    fail 'worker is not running after Redis recovery'
  fi
  wait_http "$base_url/health/live" 30
  wait_http "$worker_metrics_url/metrics" 30
  wait_http "$dispatcher_metrics_url/metrics" 30
}

start_two_dispatchers() {
  local first second redelivery="${1:-}"
  if [[ -n "$redelivery" ]]; then
    first="$("${compose[@]}" run --rm -d --no-deps -e "TRANSPORT_REDELIVERY_INTERVAL=$redelivery" dispatcher)"
    second="$("${compose[@]}" run --rm -d --no-deps -e "TRANSPORT_REDELIVERY_INTERVAL=$redelivery" dispatcher)"
  else
    first="$("${compose[@]}" run --rm -d --no-deps dispatcher)"
    second="$("${compose[@]}" run --rm -d --no-deps dispatcher)"
  fi
  run_dispatchers+=("$first" "$second")
}

sink_effects() {
  curl -fsS http://127.0.0.1:$RELAY_SINK_PORT/stats | jq -r '.effects'
}

worker_metric_value() {
  local metric="$1"
  curl -fsS "$worker_metrics_url/metrics" | awk -v metric="$metric" '$1 == metric { print $2 }'
}

admin_get() {
  curl -fsS "$base_url$1" -H "Authorization: Bearer $admin_token"
}

event_status() {
  admin_get "/v1/admin/events/$1" | jq -r '.event.status'
}

wait_status() {
  local id="$1"
  local expected="$2"
  local attempts="${3:-45}"
  local status=""
  for _ in $(seq 1 "$attempts"); do
    status="$(event_status "$id" 2>/dev/null || true)"
    if [[ "$status" == "$expected" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "last status for $id: $status" >&2
  fail "event $id did not reach $expected"
}

send_demo() {
  local id="$1"
  local body="$2"
  local timestamp signature response http_code response_body
  # Sign with the isolated Compose stack's clock. The host clock can be
  # adjusted while this long-running suite exercises service failures.
  timestamp="$(mysql_query "SELECT UNIX_TIMESTAMP()")"
  signature="$(printf '%s.%s' "$timestamp" "$body" | openssl dgst -sha256 -hmac "$secret" -binary | xxd -p -c 256)"
  if ! response="$(curl -sS -X POST "$base_url/v1/webhooks/demo" \
    -H 'Content-Type: application/json' \
    -H "X-Webhook-Id: $id" \
    -H "X-Webhook-Timestamp: $timestamp" \
    -H "X-Webhook-Signature: v1=$signature" \
    --data "$body" \
    -w $'\n%{http_code}')"; then
    echo "demo webhook request failed: id=$id" >&2
    return 1
  fi
  http_code="${response##*$'\n'}"
  response_body="${response%$'\n'*}"
  if [[ "$http_code" != 2* ]]; then
    echo "demo webhook rejected: id=$id status=$http_code response=$response_body" >&2
    return 1
  fi
  printf '%s' "$response_body"
}

mysql_query() {
	"${compose[@]}" exec -T -e MYSQL_PWD=root mysql mysql -uroot -Nse "$1" eventrelay
}

redis_query() {
  "${compose[@]}" exec -T redis redis-cli "$@"
}

sink_mode() {
  local mode="$1"
  local response http_code response_body
  if ! response="$(curl -sS -X POST http://127.0.0.1:$RELAY_SINK_PORT/mode \
    -H 'Content-Type: application/json' \
    -d "{\"mode\":\"$mode\"}" \
    -w $'\n%{http_code}')"; then
    echo "mock sink mode request failed: mode=$mode" >&2
    return 1
  fi
  http_code="${response##*$'\n'}"
  response_body="${response%$'\n'*}"
  if [[ "$http_code" != 2* ]]; then
    echo "mock sink mode rejected: mode=$mode status=$http_code response=$response_body" >&2
    return 1
  fi
}

assert_jq() {
  local json="$1"
  local expression="$2"
  if ! jq -e "$expression" >/dev/null <<<"$json"; then
    echo "assertion failed: $expression" >&2
    echo "$json" >&2
    return 1
  fi
}

assert_http_contains() {
  local url="$1"
  local pattern="$2"
  if ! curl -fsS "$url" | grep -F "$pattern" >/dev/null; then
    echo "expected $url to contain $pattern" >&2
    return 1
  fi
}

echo 'Starting isolated integration stack.'
if [[ "${INTEGRATION_NO_BUILD:-0}" != 1 ]]; then "${compose[@]}" build api; fi
"${compose[@]}" up -d --no-build mysql redis mock-sink api dispatcher worker
wait_http "$base_url/health/live" 150
wait_http "$base_url/health/ready" 150
wait_http "$worker_metrics_url/metrics"
wait_http "$dispatcher_metrics_url/metrics"

echo 'Scenario 1: duplicate ingress and payload conflict.'
id="it-duplicate-$(date +%s%N)"
body='{"scenario":"duplicate","value":1}'
first="$(send_demo "$id" "$body")"
second="$(send_demo "$id" "$body")"
conflict="$(send_demo "$id" '{"scenario":"duplicate","value":2}')"
event_id="$(jq -r '.event_id' <<<"$first")"
assert_jq "$first" '.accepted == true and .duplicate == false and .conflict == false'
assert_jq "$second" '.accepted == true and .duplicate == true and .conflict == false'
assert_jq "$conflict" '.accepted == false and .duplicate == false and .conflict == true'
wait_status "$event_id" processed
assert_jq "$(admin_get "/v1/admin/events/$event_id")" '(.conflicts | length) == 1 and .event.replay_count == 0'

echo 'Scenario 2: 50 concurrent duplicate deliveries produce one event.'
concurrent_id="it-concurrent-$(date +%s%N)"
concurrent_body='{"scenario":"concurrent","value":1}'
tmp_dir="$(mktemp -d)"
for n in $(seq 1 50); do
  send_demo "$concurrent_id" "$concurrent_body" >"$tmp_dir/$n.json" &
done
for pid in $(jobs -rp); do
  wait "$pid"
done
responses="$(jq -s '.' "$tmp_dir"/*.json)"
assert_jq "$responses" 'length == 50 and (map(select(.accepted == true)) | length) == 50'
assert_jq "$responses" 'map(select(.duplicate == false and .conflict == false)) | length == 1'
concurrent_event_id="$(jq -r '.[] | select(.duplicate == false and .conflict == false) | .event_id' <<<"$responses")"
rm -rf "$tmp_dir"
wait_status "$concurrent_event_id" processed
test "$(mysql_query "SELECT COUNT(*) FROM webhook_events WHERE provider='demo' AND external_event_id='$concurrent_id'")" = 1

echo 'Scenario 3: Redis outage does not reject durable ingress.'
"${compose[@]}" stop redis
outage_id="it-redis-outage-$(date +%s%N)"
outage_response="$(send_demo "$outage_id" '{"scenario":"redis-outage"}')"
outage_event_id="$(jq -r '.event_id' <<<"$outage_response")"
assert_jq "$outage_response" '.accepted == true'
"${compose[@]}" start redis
ensure_recovery_services
wait_status "$outage_event_id" processed 60

echo 'Scenario 4: Redis stream loss is recovered from the MySQL Outbox.'
"${compose[@]}" stop worker
stream_loss_id="it-stream-loss-$(date +%s%N)"
stream_loss_response="$(send_demo "$stream_loss_id" '{"scenario":"stream-loss"}')"
stream_loss_event_id="$(jq -r '.event_id' <<<"$stream_loss_response")"
assert_jq "$stream_loss_response" '.accepted == true'
for _ in $(seq 1 20); do
  if [[ "$(event_status "$stream_loss_event_id" 2>/dev/null || true)" == "queued" ]]; then break; fi
  sleep 1
done
redis_query FLUSHALL >/dev/null
"${compose[@]}" up -d worker
wait_status "$stream_loss_event_id" processed 60

echo 'Scenario 5: stale same-cycle Redis delivery is discarded.'
stale_id="it-stale-$(date +%s%N)"
stale_response="$(send_demo "$stale_id" '{"scenario":"stale"}')"
stale_event_id="$(jq -r '.event_id' <<<"$stale_response")"
wait_status "$stale_event_id" processed
stale_fields="$(mysql_query "SELECT id,cycle_no,delivery_seq FROM outbox_messages WHERE event_id='$stale_event_id' ORDER BY created_at LIMIT 1")"
read -r stale_outbox stale_cycle stale_seq <<<"$stale_fields"
redis_query XADD eventrelay:events '*' outbox_id "$stale_outbox" event_id "$stale_event_id" cycle_no "$stale_cycle" delivery_seq "$stale_seq" >/dev/null
sleep 2
test "$(event_status "$stale_event_id")" = processed

echo 'Scenario 6: pointer repair and concurrent Reconciler ownership.'
"${compose[@]}" stop dispatcher worker
repair_id="it-repair-$(date +%s%N)"
repair_response="$(send_demo "$repair_id" '{"scenario":"pointer-repair"}')"
repair_event_id="$(jq -r '.event_id' <<<"$repair_response")"
mysql_query "UPDATE webhook_events SET active_outbox_id=NULL WHERE id='$repair_event_id'"
"${compose[@]}" up -d worker
start_two_dispatchers
wait_status "$repair_event_id" processed 60
test "$(mysql_query "SELECT COUNT(*) FROM outbox_messages WHERE event_id='$repair_event_id' AND cycle_no=1 AND delivery_seq=1")" = 1
remove_run_dispatchers
"${compose[@]}" up -d dispatcher

echo 'Scenario 7: same-cycle stale delivery is ACKed without a new Attempt.'
sink_mode 'always-500'
stale_cycle_id="it-stale-cycle-$(date +%s%N)"
stale_cycle_response="$(send_demo "$stale_cycle_id" '{"scenario":"stale-cycle"}')"
stale_cycle_event_id="$(jq -r '.event_id' <<<"$stale_cycle_response")"
wait_status "$stale_cycle_event_id" retry_scheduled 45
stale_cycle_fields="$(mysql_query "SELECT id,cycle_no,delivery_seq FROM outbox_messages WHERE event_id='$stale_cycle_event_id' AND delivery_seq=1")"
read -r stale_cycle_outbox stale_cycle_no stale_delivery_seq <<<"$stale_cycle_fields"
stale_cycle_attempts_before="$(mysql_query "SELECT COUNT(*) FROM webhook_attempts WHERE event_id='$stale_cycle_event_id'")"
if [[ "$stale_cycle_attempts_before" != "1" ]]; then
  echo "same-cycle stale setup invariant failed: attempts=$stale_cycle_attempts_before" >&2
  exit 1
fi
stale_delivery_metric_before="$(worker_metric_value eventrelay_stale_delivery_total)"
redis_query XADD eventrelay:events '*' outbox_id "$stale_cycle_outbox" event_id "$stale_cycle_event_id" cycle_no "$stale_cycle_no" delivery_seq "$stale_delivery_seq" >/dev/null
stale_delivery_metric_after="$stale_delivery_metric_before"
for _ in $(seq 1 15); do
  stale_delivery_metric_after="$(worker_metric_value eventrelay_stale_delivery_total)"
  if [[ "$stale_delivery_metric_after" -gt "$stale_delivery_metric_before" ]]; then break; fi
  sleep 1
done
stale_cycle_attempts_after="$(mysql_query "SELECT COUNT(*) FROM webhook_attempts WHERE event_id='$stale_cycle_event_id'")"
if [[ "$stale_delivery_metric_after" -le "$stale_delivery_metric_before" || "$stale_cycle_attempts_after" != "1" ]]; then
  echo "same-cycle stale invariant failed: stale_delivery_before=$stale_delivery_metric_before stale_delivery_after=$stale_delivery_metric_after attempts=$stale_cycle_attempts_after" >&2
  exit 1
fi
sink_mode ''
wait_status "$stale_cycle_event_id" processed 60
stale_cycle_attempts_final="$(mysql_query "SELECT COUNT(*) FROM webhook_attempts WHERE event_id='$stale_cycle_event_id'")"
if [[ "$stale_cycle_attempts_final" != "2" ]]; then
  echo "same-cycle stale completion invariant failed: attempts=$stale_cycle_attempts_final" >&2
  exit 1
fi

echo 'Scenario 8: lease expiry at the attempt limit moves the event to DLQ.'
sink_mode 'slow-8s'
lease_id="it-lease-max-$(date +%s%N)"
lease_response="$(send_demo "$lease_id" '{"scenario":"lease-max"}')"
lease_event_id="$(jq -r '.event_id' <<<"$lease_response")"
wait_status "$lease_event_id" dead_letter 90
sink_mode ''
sleep 8
lease_details="$(admin_get "/v1/admin/events/$lease_event_id")"
assert_jq "$lease_details" '.event.status == "dead_letter" and ([.attempts[] | select(.outcome == "abandoned")] | length) >= 1'

echo 'Scenario 9: normal retry chain is 500 -> retry -> 500 -> retry -> 200.'
before_effects="$(sink_effects)"
sink_mode 'fail-first-2'
retry_id="it-retry-chain-$(date +%s%N)"
retry_response="$(send_demo "$retry_id" '{"scenario":"retry-chain"}')"
retry_event_id="$(jq -r '.event_id' <<<"$retry_response")"
wait_status "$retry_event_id" processed 90
sink_mode ''
retry_details="$(admin_get "/v1/admin/events/$retry_event_id")"
assert_jq "$retry_details" '.event.status == "processed" and .event.attempt_count == 3 and .event.delivery_seq == 3 and ([.attempts[].outcome] == ["retryable_failure", "retryable_failure", "success"])'
after_effects="$(sink_effects)"
test "$((after_effects - before_effects))" = 1

echo 'Scenario 10: failed-idempotency replay remains effective.'
sink_mode 'always-400'
failed_replay_id="it-failed-replay-$(date +%s%N)"
failed_replay_response="$(send_demo "$failed_replay_id" '{"scenario":"failed-replay"}')"
failed_replay_event_id="$(jq -r '.event_id' <<<"$failed_replay_response")"
wait_status "$failed_replay_event_id" dead_letter 30
sink_mode ''
replay_response="$(curl -fsS -X POST "$base_url/v1/admin/events/$failed_replay_event_id/replay" \
  -H "Authorization: Bearer $admin_token" \
  -H 'Content-Type: application/json' \
  -d '{"reason":"downstream recovered"}')"
assert_jq "$replay_response" '.accepted == true and .cycle_no == 2'
wait_status "$failed_replay_event_id" processed 60
assert_jq "$(admin_get "/v1/admin/events/$failed_replay_event_id")" '.event.replay_count == 1 and (.replays | length) == 1 and ([.attempts[] | select(.cycle_no == 2)] | length) >= 1'

echo 'Scenario 11: publisher restart recovers a durable event.'
"${compose[@]}" stop dispatcher worker
crash_id="it-dispatcher-restart-$(date +%s%N)"
crash_response="$(send_demo "$crash_id" '{"scenario":"dispatcher-restart"}')"
crash_event_id="$(jq -r '.event_id' <<<"$crash_response")"
sleep 1
"${compose[@]}" up -d dispatcher worker
wait_status "$crash_event_id" processed 60
test "$(mysql_query "SELECT COUNT(*) FROM webhook_events WHERE id='$crash_event_id'")" = 1

echo 'Scenario 12: Publisher claim timeout recovers after a pre-XADD crash window.'
"${compose[@]}" stop dispatcher worker
claim_timeout_id="it-claim-timeout-$(date +%s%N)"
PUBLISHER_TEST_PAUSE_AFTER_CLAIM=30s PUBLISHER_TEST_PAUSE_AFTER_XADD=0s "${compose[@]}" up -d --force-recreate dispatcher
claim_timeout_response="$(send_demo "$claim_timeout_id" '{"scenario":"claim-timeout"}')"
claim_timeout_event_id="$(jq -r '.event_id' <<<"$claim_timeout_response")"
claim_timeout_outbox="$(mysql_query "SELECT active_outbox_id FROM webhook_events WHERE id='$claim_timeout_event_id'")"
claim_timeout_token=""
for _ in $(seq 1 20); do
  claim_timeout_token="$(mysql_query "SELECT COALESCE(claim_token,'') FROM outbox_messages WHERE id='$claim_timeout_outbox'")"
  if [[ -n "$claim_timeout_token" ]]; then break; fi
  sleep 1
done
test -n "$claim_timeout_token"
"${compose[@]}" kill dispatcher
"${compose[@]}" stop dispatcher >/dev/null 2>&1 || true
"${compose[@]}" rm -sf dispatcher >/dev/null 2>&1 || true
PUBLISHER_TEST_PAUSE_AFTER_CLAIM=0s PUBLISHER_TEST_PAUSE_AFTER_XADD=0s "${compose[@]}" up -d dispatcher
sleep 4
"${compose[@]}" up -d worker
wait_status "$claim_timeout_event_id" processed 60
test "$(mysql_query "SELECT publish_count FROM outbox_messages WHERE id='$claim_timeout_outbox'")" -ge 1

echo 'Scenario 13: XADD-before-finalize recovery produces one business effect.'
"${compose[@]}" stop dispatcher worker
xadd_recovery_id="it-xadd-recovery-$(date +%s%N)"
stream_length_before="$(redis_query XLEN eventrelay:events)"
PUBLISHER_TEST_PAUSE_AFTER_CLAIM=0s PUBLISHER_TEST_PAUSE_AFTER_XADD=30s "${compose[@]}" up -d --force-recreate dispatcher
xadd_recovery_response="$(send_demo "$xadd_recovery_id" '{"scenario":"xadd-recovery"}')"
xadd_recovery_event_id="$(jq -r '.event_id' <<<"$xadd_recovery_response")"
xadd_recovery_outbox="$(mysql_query "SELECT active_outbox_id FROM webhook_events WHERE id='$xadd_recovery_event_id'")"
stream_length_after=""
xadd_recovery_token=""
for _ in $(seq 1 20); do
  stream_length_after="$(redis_query XLEN eventrelay:events)"
  xadd_recovery_token="$(mysql_query "SELECT COALESCE(claim_token,'') FROM outbox_messages WHERE id='$xadd_recovery_outbox'")"
  if [[ "$stream_length_after" -gt "$stream_length_before" && -n "$xadd_recovery_token" ]]; then break; fi
  sleep 1
done
test "$stream_length_after" -gt "$stream_length_before"
test -n "$xadd_recovery_token"
test -z "$(mysql_query "SELECT COALESCE(first_published_at,'') FROM outbox_messages WHERE id='$xadd_recovery_outbox'")"
before_effects="$(sink_effects)"
"${compose[@]}" kill dispatcher
"${compose[@]}" stop dispatcher >/dev/null 2>&1 || true
"${compose[@]}" rm -sf dispatcher >/dev/null 2>&1 || true
PUBLISHER_TEST_PAUSE_AFTER_CLAIM=0s PUBLISHER_TEST_PAUSE_AFTER_XADD=0s "${compose[@]}" up -d dispatcher
sleep 4
"${compose[@]}" up -d worker
wait_status "$xadd_recovery_event_id" processed 60
after_effects="$(sink_effects)"
test "$((after_effects - before_effects))" = 1

echo 'Scenario 14: Publisher transition fencing never overwrites a Worker state.'
"${compose[@]}" stop dispatcher worker
sink_mode ''
fence_id="it-publisher-fence-$(date +%s%N)"
PUBLISHER_TEST_PAUSE_AFTER_CLAIM=0s PUBLISHER_TEST_PAUSE_AFTER_XADD=5s "${compose[@]}" up -d --force-recreate dispatcher
"${compose[@]}" up -d worker
fence_response="$(send_demo "$fence_id" '{"scenario":"publisher-fence"}')"
fence_event_id="$(jq -r '.event_id' <<<"$fence_response")"
fence_observed_processed=0
for _ in $(seq 1 10); do
  if [[ "$(event_status "$fence_event_id" 2>/dev/null || true)" == "processed" ]]; then break; fi
  sleep 1
done
if [[ "$(event_status "$fence_event_id")" == "processed" ]]; then
  fence_observed_processed=1
fi
test "$fence_observed_processed" = 1
sleep 6
test "$(event_status "$fence_event_id")" = processed
assert_http_contains "$dispatcher_metrics_url/metrics" 'eventrelay_publisher_event_transition_skipped_total'
PUBLISHER_TEST_PAUSE_AFTER_CLAIM=0s PUBLISHER_TEST_PAUSE_AFTER_XADD=0s "${compose[@]}" up -d --force-recreate dispatcher

echo 'Scenario 15: concurrent Dispatcher claims create one valid publication.'
"${compose[@]}" stop dispatcher worker
concurrent_claim_id="it-concurrent-claim-$(date +%s%N)"
concurrent_claim_response="$(send_demo "$concurrent_claim_id" '{"scenario":"concurrent-claim"}')"
concurrent_claim_event_id="$(jq -r '.event_id' <<<"$concurrent_claim_response")"
start_two_dispatchers 60s
concurrent_claim_outboxes=""
concurrent_claim_publish_count=""
for _ in $(seq 1 15); do
  concurrent_claim_outboxes="$(mysql_query "SELECT COUNT(*) FROM outbox_messages WHERE event_id='$concurrent_claim_event_id' AND cycle_no=1 AND delivery_seq=1")"
  concurrent_claim_publish_count="$(mysql_query "SELECT publish_count FROM outbox_messages WHERE event_id='$concurrent_claim_event_id' AND cycle_no=1 AND delivery_seq=1")"
  if [[ "$concurrent_claim_outboxes" == "1" && "$concurrent_claim_publish_count" == "1" ]]; then
    break
  fi
  sleep 1
done
if [[ "$concurrent_claim_outboxes" != "1" || "$concurrent_claim_publish_count" != "1" ]]; then
  echo "concurrent claim invariant failed: outboxes=$concurrent_claim_outboxes publish_count=$concurrent_claim_publish_count" >&2
  exit 1
fi
remove_run_dispatchers
"${compose[@]}" up -d dispatcher worker
wait_status "$concurrent_claim_event_id" processed 60

echo 'Scenario 16: Reconciler creates one Outbox when the current row is missing.'
"${compose[@]}" stop dispatcher worker
missing_outbox_id="it-missing-outbox-$(date +%s%N)"
missing_outbox_response="$(send_demo "$missing_outbox_id" '{"scenario":"missing-outbox"}')"
missing_outbox_event_id="$(jq -r '.event_id' <<<"$missing_outbox_response")"
mysql_query "DELETE FROM outbox_messages WHERE event_id='$missing_outbox_event_id' AND cycle_no=1 AND delivery_seq=1"
mysql_query "UPDATE webhook_events SET active_outbox_id=NULL WHERE id='$missing_outbox_event_id'"
"${compose[@]}" up -d worker
start_two_dispatchers
wait_status "$missing_outbox_event_id" processed 60
test "$(mysql_query "SELECT COUNT(*) FROM outbox_messages WHERE event_id='$missing_outbox_event_id' AND cycle_no=1 AND delivery_seq=1")" = 1
remove_run_dispatchers
"${compose[@]}" up -d dispatcher

echo 'Scenario 17: health and process-local metrics endpoints are available.'
metrics_id="it-metrics-$(date +%s%N)"
metrics_response="$(send_demo "$metrics_id" '{"scenario":"metrics"}')"
metrics_event_id="$(jq -r '.event_id' <<<"$metrics_response")"
wait_status "$metrics_event_id" processed 60
assert_http_contains "$base_url/metrics" 'eventrelay_webhook_requests_total'
assert_http_contains "$worker_metrics_url/metrics" 'eventrelay_attempts_total'
assert_http_contains "$dispatcher_metrics_url/metrics" 'eventrelay_outbox_publish_total'
curl -fsS "$base_url/health/live" | jq -e '.status == "ok"' >/dev/null

echo 'integration suite passed'
