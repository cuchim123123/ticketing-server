#!/bin/sh
set -eu

# Debezium PostgreSQL Transactional Outbox CDC registration (ISS-016).
# IMPORTANT:
# 1. Mixed SQS+KAFKA outbox tables (catalog, campaign, admission, booking, payment, ticketing)
#    filter exclusively to Kafka inserts at the PostgreSQL 17 logical-decoding layer via:
#      CREATE PUBLICATION dbz_publication FOR TABLE public.outbox_events
#        WHERE (destination_type = 'KAFKA') WITH (publish = 'insert');
#    WITH (publish = 'insert') both matches append-only Outbox EventRouter semantics and avoids
#    PG17 SQLState 42P10 when Java SQS relay workers UPDATE status/attempt_count on outbox_events.
#    publication.autocreate.mode=disabled guarantees a connector NEVER falls back to an unfiltered publication.
# 2. When Debezium CDC connectors are active, set *_KAFKA_RELAY_ENABLED=false on the 7 PostgreSQL
#    services so Kafka events are published exclusively by CDC while Java workers continue relaying SQS FIFO commands.

CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://127.0.0.1:8093}"
PG_HOST="${POSTGRES_HOST:-127.0.0.1}"
PG_PORT="${POSTGRES_PORT:-5432}"
PG_ADMIN_USER="${POSTGRES_ADMIN_USER:-ticketing_admin}"
PG_ADMIN_PASSWORD="${POSTGRES_ADMIN_PASSWORD:-local-admin-pass-only}"
DEBEZIUM_USER="${DEBEZIUM_CDC_USER:-debezium_cdc}"
DEBEZIUM_PASS="${DEBEZIUM_CDC_PASSWORD:-local-debezium-pass}"

ensure_publication() {
  db="$1"
  filter_kafka="$2"
  if ! command -v psql >/dev/null 2>&1; then
    echo "psql not available locally; assuming filtered dbz_publication and SELECT grant exist on $db"
    return
  fi
  PGPASSWORD="$PG_ADMIN_PASSWORD" psql -h "$PG_HOST" -p "$PG_PORT" -U "$PG_ADMIN_USER" -d "$db" -v ON_ERROR_STOP=1 <<SQL
GRANT SELECT ON TABLE public.outbox_events TO $DEBEZIUM_USER;
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
    IF '$filter_kafka' = 'true' THEN
      EXECUTE 'CREATE PUBLICATION dbz_publication FOR TABLE public.outbox_events WHERE (destination_type = ''KAFKA'') WITH (publish = ''insert'')';
    ELSE
      EXECUTE 'CREATE PUBLICATION dbz_publication FOR TABLE public.outbox_events WITH (publish = ''insert'')';
    END IF;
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
  key_field="$5"
  payload_field="$6"
  route_field="$7"
  filter_kafka="$8"

  ensure_publication "$db" "$filter_kafka"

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
      \"publication.autocreate.mode\": \"disabled\",
      \"publication.name\": \"dbz_publication\",
      \"slot.name\": \"$slot\",
      \"table.include.list\": \"public.outbox_events\",
      \"transforms\": \"outbox\",
      \"transforms.outbox.type\": \"io.debezium.transforms.outbox.EventRouter\",
      \"transforms.outbox.table.field.event.id\": \"id\",
      \"transforms.outbox.table.field.event.key\": \"$key_field\",
      \"transforms.outbox.table.field.event.type\": \"event_type\",
      \"transforms.outbox.table.field.event.payload\": \"$payload_field\",
      \"transforms.outbox.route.by.field\": \"$route_field\",
      \"transforms.outbox.route.topic.replacement\": \"$topic\",
      \"tombstones.on.delete\": \"false\"
    }" >/dev/null
  echo "Registered Debezium outbox connector: $name -> $topic (pg_publication_kafka_filter=$filter_kafka)"
}

wait_for_connect

# identity_db outbox_events is Kafka-only (no destination_type column)
register_outbox_connector "outbox-identity" "identity_db" "slot_identity" "ticketing.identity.events.v1" "aggregate_id" "payload" "event_type" "false"

# Mixed SQS+KAFKA outbox tables strictly filter to destination_type='KAFKA' via PostgreSQL 17 publication row filter
register_outbox_connector "outbox-catalog" "catalog_db" "slot_catalog" "ticketing.catalog.events.v1" "partition_or_group_key" "payload_json" "topic_or_queue" "true"
register_outbox_connector "outbox-campaign" "campaign_db" "slot_campaign" "ticketing.campaign.events.v1" "partition_or_group_key" "payload_json" "topic_or_queue" "true"
register_outbox_connector "outbox-admission" "admission_db" "slot_admission" "ticketing.admission.events.v1" "partition_or_group_key" "payload_json" "topic_or_queue" "true"
register_outbox_connector "outbox-booking" "booking_db" "slot_booking" "ticketing.booking.events.v1" "partition_or_group_key" "payload_json" "topic_or_queue" "true"
register_outbox_connector "outbox-payment" "payment_db" "slot_payment" "ticketing.payment.events.v1" "partition_or_group_key" "payload_json" "topic_or_queue" "true"
register_outbox_connector "outbox-ticketing" "ticketing_db" "slot_ticketing" "ticketing.entitlement.events.v1" "partition_or_group_key" "payload_json" "topic_or_queue" "true"
