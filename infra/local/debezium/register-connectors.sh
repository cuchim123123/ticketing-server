#!/bin/sh
set -eu

CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://127.0.0.1:8093}"

register_outbox_connector() {
  name="$1"
  db="$2"
  user="$3"
  pass="$4"
  slot="$5"
  topic="$6"
  key_field="${7:-partition_or_group_key}"
  payload_field="${8:-payload_json}"
  route_field="${9:-topic_or_queue}"
  curl -fsS -X PUT "$CONNECT_URL/connectors/$name/config" \
    -H "Content-Type: application/json" \
    -d "{
      \"connector.class\": \"io.debezium.connector.postgresql.PostgresConnector\",
      \"database.hostname\": \"postgres\",
      \"database.port\": \"5432\",
      \"database.user\": \"$user\",
      \"database.password\": \"$pass\",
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
  echo "Registered Debezium outbox connector: $name -> $topic"
}

register_outbox_connector "outbox-identity" "identity_db" "debezium_cdc" "local-debezium-pass" "slot_identity" "ticketing.identity.events.v1" "aggregate_id" "payload" "event_type"
register_outbox_connector "outbox-catalog" "catalog_db" "debezium_cdc" "local-debezium-pass" "slot_catalog" "ticketing.catalog.events.v1"
register_outbox_connector "outbox-campaign" "campaign_db" "debezium_cdc" "local-debezium-pass" "slot_campaign" "ticketing.campaign.events.v1"
register_outbox_connector "outbox-admission" "admission_db" "debezium_cdc" "local-debezium-pass" "slot_admission" "ticketing.admission.events.v1"
register_outbox_connector "outbox-booking" "booking_db" "debezium_cdc" "local-debezium-pass" "slot_booking" "ticketing.booking.events.v1"
register_outbox_connector "outbox-payment" "payment_db" "debezium_cdc" "local-debezium-pass" "slot_payment" "ticketing.payment.events.v1"
register_outbox_connector "outbox-ticketing" "ticketing_db" "debezium_cdc" "local-debezium-pass" "slot_ticketing" "ticketing.ticketing.events.v1"
