#!/bin/sh
set -eu

PASS="${INVENTORY_REDIS_PASSWORD:?INVENTORY_REDIS_PASSWORD is required}"
NODES="redis-inv-1:7001 redis-inv-2:7002 redis-inv-3:7003 redis-inv-4:7004 redis-inv-5:7005 redis-inv-6:7006"

for node in $NODES; do
  host="${node%:*}"
  port="${node#*:}"
  attempt=0
  until redis-cli --no-auth-warning -h "$host" -p "$port" --user inventory_app -a "$PASS" ping 2>/dev/null | grep -q PONG; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 30 ]; then
      echo "Timed out waiting for $node" >&2
      exit 1
    fi
    sleep 1
  done
done

if redis-cli --no-auth-warning -h redis-inv-1 -p 7001 --user inventory_app -a "$PASS" cluster info | grep -q "cluster_state:ok"; then
  echo "Redis inventory cluster already initialized."
  exit 0
fi

redis-cli --no-auth-warning --user inventory_app -a "$PASS" \
  --cluster create $NODES --cluster-replicas 1 --cluster-yes

attempt=0
until redis-cli --no-auth-warning -h redis-inv-1 -p 7001 --user inventory_app -a "$PASS" cluster info | grep -q "cluster_state:ok"; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 30 ]; then
    echo "Redis inventory cluster failed to reach cluster_state:ok" >&2
    exit 1
  fi
  sleep 1
done

SLOTS=$(redis-cli --no-auth-warning -h redis-inv-1 -p 7001 --user inventory_app -a "$PASS" cluster info | awk -F: '/cluster_slots_assigned/{gsub(/\r/,"",$2); print $2}')
if [ "$SLOTS" != "16384" ]; then
  echo "Expected 16384 slots assigned, got $SLOTS" >&2
  exit 1
fi

echo "Redis inventory cluster ready (16384 slots covered, 3 primaries + 3 replicas)."
