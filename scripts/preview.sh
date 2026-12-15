#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
unset EVENTRELAY_URL DEMO_UI_URL ADMIN_TOKEN DEMO_WEBHOOK_SECRET
export ENV_FILE=.env.integration.example
export RELAY_API_PORT=${RELAY_API_PORT:-18080}
export RELAY_HEALTH_PORT=${RELAY_HEALTH_PORT:-18081}
export RELAY_SINK_PORT=${RELAY_SINK_PORT:-18082}
export RELAY_UI_PORT=${RELAY_UI_PORT:-18083}
export RELAY_WORKER_METRICS_PORT=${RELAY_WORKER_METRICS_PORT:-18084}
export RELAY_DISPATCHER_METRICS_PORT=${RELAY_DISPATCHER_METRICS_PORT:-18085}
compose=(docker compose --env-file "$ENV_FILE" -p eventrelay-preview -f docker-compose.yml --profile demo)
case "${1:-up}" in
  down) "${compose[@]}" down -v --remove-orphans ;;
  smoke) python3 scripts/demo-ui-smoke.py ;;
  up)
    "${compose[@]}" build api
    "${compose[@]}" up -d --no-build
    ./scripts/demo.sh
    echo "Open http://127.0.0.1:$RELAY_UI_PORT"
    ;;
  *) exit 2 ;;
esac
