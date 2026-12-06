#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

COMPOSE_PROJECT="${COMPOSE_PROJECT_NAME:-ticketing-live}"
PG_CONTAINER="${POSTGRES_CONTAINER:-${COMPOSE_PROJECT}-postgres-1}"
CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://127.0.0.1:${CONNECT_PORT:-8093}}"

# Create PostgreSQL 17 filtered publications matching infra/local/debezium/register-connectors.sh (ISS-016)
docker exec -i "$PG_CONTAINER" psql -U ticketing_admin -d identity_db -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
GRANT SELECT ON TABLE public.outbox_events TO debezium_cdc;
DROP PUBLICATION IF EXISTS dbz_publication;
CREATE PUBLICATION dbz_publication FOR TABLE public.outbox_events WITH (publish = 'insert');
SQL

for db in catalog_db campaign_db admission_db booking_db payment_db ticketing_db; do
  docker exec -i "$PG_CONTAINER" psql -U ticketing_admin -d "$db" -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
GRANT SELECT ON TABLE public.outbox_events TO debezium_cdc;
DROP PUBLICATION IF EXISTS dbz_publication;
CREATE PUBLICATION dbz_publication FOR TABLE public.outbox_events
  WHERE (destination_type = 'KAFKA') WITH (publish = 'insert');
SQL
done

DEBEZIUM_CONNECT_URL="$CONNECT_URL" sh "$REPO_ROOT/infra/local/debezium/register-connectors.sh"

# Poll up to 45s until all 7 Debezium connectors and their tasks are RUNNING
CONNECTORS=(outbox-identity outbox-catalog outbox-campaign outbox-admission outbox-booking outbox-payment outbox-ticketing)
DEADLINE=$((SECONDS + 45))
while [ "$SECONDS" -lt "$DEADLINE" ]; do
  ALL_RUNNING=1
  for c in "${CONNECTORS[@]}"; do
    status_json=$(curl -fsS "$CONNECT_URL/connectors/$c/status" 2>/dev/null || echo "{}")
    if ! echo "$status_json" | grep -q '"state":"RUNNING"' || ! echo "$status_json" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
      ALL_RUNNING=0
      break
    fi
  done
  if [ "$ALL_RUNNING" = "1" ]; then
    break
  fi
  sleep 2
done

FAILED=0
for c in "${CONNECTORS[@]}"; do
  status_json=$(curl -fsS "$CONNECT_URL/connectors/$c/status" 2>/dev/null || echo "{}")
  printf "%s -> %s\n" "$c" "$status_json"
  if ! echo "$status_json" | grep -q '"state":"RUNNING"' || ! echo "$status_json" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
    FAILED=1
  fi
done

if [ "$FAILED" != "0" ]; then
  echo "ERROR: One or more Debezium CDC connectors failed to reach RUNNING state." >&2
  exit 1
fi
echo "ALL_7_DEBEZIUM_CDC_CONNECTORS_RUNNING"
