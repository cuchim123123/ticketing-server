#!/usr/bin/env bash
set -euo pipefail

# Grant Debezium read permission + publication privileges on Flyway-created outbox_events tables
for db in identity_db catalog_db campaign_db admission_db booking_db payment_db ticketing_db; do
  docker exec ticketing-live-postgres-1 psql -U ticketing_admin -d "$db" -c \
    "GRANT SELECT ON TABLE public.outbox_events TO debezium_cdc; ALTER TABLE public.outbox_events REPLICA IDENTITY FULL; DROP PUBLICATION IF EXISTS dbz_publication; CREATE PUBLICATION dbz_publication FOR TABLE public.outbox_events;" >/dev/null
done

sh infra/local/debezium/register-connectors.sh
sleep 6
for c in outbox-identity outbox-catalog outbox-campaign outbox-admission outbox-booking outbox-payment outbox-ticketing; do
  printf "%s -> " "$c"
  curl -s "http://127.0.0.1:8093/connectors/$c/status"
  echo ""
done
