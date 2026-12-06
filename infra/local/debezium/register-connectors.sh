#!/bin/sh
set -eu

# Debezium PostgreSQL Transactional Outbox CDC registration (AUD-01 / AUD-04).
# All 7 PostgreSQL services publish Kafka integration events exclusively via their dedicated
# append-only `public.kafka_outbox_events` table (completely separated from SQS `outbox_events`).
#
# 1. Each database publishes ONLY `public.kafka_outbox_events` with `WITH (publish = 'insert')`
#    and `publication.autocreate.mode=disabled`.
# 2. All 7 connectors use identical Outbox EventRouter settings with:
#      - snapshot.mode = no_data
#      - transforms.outbox.table.expand.json.payload = true
#      - transforms.outbox.table.fields.additional.placement = event_type:header:eventType
# 3. When Debezium CDC connectors are active, set *_KAFKA_RELAY_ENABLED=false on the 7 PostgreSQL
#    services so Kafka events are published exclusively by CDC while Java workers relay SQS FIFO.

CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://127.0.0.1:8093}"
PG_HOST="${POSTGRES_HOST:-127.0.0.1}"
PG_PORT="${POSTGRES_PORT:-5432}"
PG_ADMIN_USER="${POSTGRES_ADMIN_USER:-ticketing_admin}"
PG_ADMIN_PASSWORD="${POSTGRES_ADMIN_PASSWORD:-local-admin-pass-only}"
POSTGRES_CONTAINER="${POSTGRES_CONTAINER:-ticketing-postgres}"
DEBEZIUM_USER="${DEBEZIUM_CDC_USER:-debezium_cdc}"
DEBEZIUM_PASS="${DEBEZIUM_CDC_PASSWORD:-local-debezium-pass}"

run_psql() {
  db="$1"
  if command -v psql >/dev/null 2>&1; then
    PGPASSWORD="$PG_ADMIN_PASSWORD" psql -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "$db" -v ON_ERROR_STOP=1
  elif command -v docker >/dev/null 2>&1; then
    docker exec -i "$POSTGRES_CONTAINER" env PGPASSWORD="$PG_ADMIN_PASSWORD" \
      psql -U "$PG_ADMIN_USER" -d "$db" -v ON_ERROR_STOP=1
  else
    echo "Neither psql nor docker is available to configure dbz_publication on $db" >&2
    exit 1
  fi
}

ensure_publication() {
  db="$1"
  run_psql "$db" <<SQL
GRANT SELECT ON TABLE public.kafka_outbox_events TO $DEBEZIUM_USER;
DO \$\$
DECLARE
  pub_matches integer;
  pub_total integer;
BEGIN
  SELECT COUNT(*) INTO pub_total
    FROM pg_publication_tables
   WHERE pubname = 'dbz_publication';
  SELECT COUNT(*) INTO pub_matches
    FROM pg_publication_tables
   WHERE pubname = 'dbz_publication'
     AND schemaname = 'public'
     AND tablename = 'kafka_outbox_events';

  IF pub_total <> 1 OR pub_matches <> 1 THEN
    IF EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
      EXECUTE 'DROP PUBLICATION dbz_publication';
    END IF;
    EXECUTE 'CREATE PUBLICATION dbz_publication FOR TABLE public.kafka_outbox_events WITH (publish = ''insert'')';
  END IF;
END
\$\$;
SQL
}

wait_for_connect() {
  attempt=0
  until curl -fsS "$CONNECT_URL/connectors" >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 30 ]; then
      echo "Timed out waiting for Debezium Connect at $CONNECT_URL" >&2
      exit 1
    fi
    sleep 2
  done
}

register_outbox_connector() {
  name="$1"
  db="$2"
  slot="$3"
  topic="$4"

  ensure_publication "$db"

  curl -fsS -X PUT "$CONNECT_URL/connectors/$name/config" \
    -H "Content-Type: application/json" \
    -d "{
      \"connector.class\": \"io.debezium.connector.postgresql.PostgresConnector\",
      \"database.hostname\": \"postgres\",
      \"database.port\": \"5432\",
      \"database.user\": \"$DEBEZIUM_USER\",
      \"database.password\": \"$DEBEZIUM_PASS\",
      \"database.dbname\": \"$db\",
      \"topic.prefix\": \"cdc.$db\",
      \"plugin.name\": \"pgoutput\",
      \"snapshot.mode\": \"no_data\",
      \"publication.autocreate.mode\": \"disabled\",
      \"publication.name\": \"dbz_publication\",
      \"slot.name\": \"$slot\",
      \"table.include.list\": \"public.kafka_outbox_events\",
      \"transforms\": \"outbox\",
      \"transforms.outbox.type\": \"io.debezium.transforms.outbox.EventRouter\",
      \"transforms.outbox.table.field.event.id\": \"id\",
      \"transforms.outbox.table.field.event.key\": \"partition_key\",
      \"transforms.outbox.table.field.event.type\": \"event_type\",
      \"transforms.outbox.table.field.event.payload\": \"payload_json\",
      \"transforms.outbox.table.expand.json.payload\": \"true\",
      \"transforms.outbox.table.fields.additional.placement\": \"event_type:header:eventType\",
      \"transforms.outbox.route.by.field\": \"topic\",
      \"transforms.outbox.route.topic.replacement\": \"$topic\",
      \"tombstones.on.delete\": \"false\"
    }" >/dev/null
  echo "Registered Debezium outbox connector: $name -> $topic (table=public.kafka_outbox_events)"
}

wait_for_connect

register_outbox_connector "outbox-identity" "identity_db" "slot_identity" "ticketing.identity.events.v1"
register_outbox_connector "outbox-catalog" "catalog_db" "slot_catalog" "ticketing.catalog.events.v1"
register_outbox_connector "outbox-campaign" "campaign_db" "slot_campaign" "ticketing.campaign.events.v1"
register_outbox_connector "outbox-admission" "admission_db" "slot_admission" "ticketing.admission.events.v1"
register_outbox_connector "outbox-booking" "booking_db" "slot_booking" "ticketing.booking.events.v1"
register_outbox_connector "outbox-payment" "payment_db" "slot_payment" "ticketing.payment.events.v1"
register_outbox_connector "outbox-ticketing" "ticketing_db" "slot_ticketing" "ticketing.entitlement.events.v1"
