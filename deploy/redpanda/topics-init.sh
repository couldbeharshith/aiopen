#!/usr/bin/env bash
# Creates the event topics and their DLQs (keep in sync with common.events.TOPICS).
# Existing topics get their retention and cleanup policy re-applied; partition counts
# are never changed automatically because that would remap keys to partitions.
set -euo pipefail

DAY_MS=86400000
RPK=(rpk -X "brokers=${KAFKA_BOOTSTRAP_SERVERS}" -X "admin.hosts=${REDPANDA_ADMIN_HOSTS}")

ensure_topic() {
  local name=$1 partitions=$2 retention_days=$3 cleanup=$4
  local retention_ms=$((retention_days * DAY_MS))
  local current
  current=$("${RPK[@]}" topic list | awk -v name="$name" 'NR > 1 && $1 == name {print $2}')
  if [[ -n "$current" ]]; then
    "${RPK[@]}" topic alter-config "$name" \
      --set "retention.ms=${retention_ms}" --set "cleanup.policy=${cleanup}" >/dev/null
    if [[ "$current" != "$partitions" ]]; then
      echo "topics-init: WARNING $name has $current partitions, expected $partitions" >&2
    fi
    echo "topics-init: kept $name"
  else
    "${RPK[@]}" topic create "$name" --partitions "$partitions" --replicas 1 \
      --topic-config "retention.ms=${retention_ms}" --topic-config "cleanup.policy=${cleanup}" >/dev/null
    echo "topics-init: created $name (${partitions} partitions, ${retention_days} days, ${cleanup})"
  fi
}

"${RPK[@]}" cluster config set auto_create_topics_enabled false >/dev/null

ensure_topic inventory.events.v1 24 30 delete
ensure_topic inventory.catalog.v1 6 30 compact,delete
ensure_topic inventory.commands.v1 24 7 delete
ensure_topic checkout.orders.v1 12 30 delete

for topic in inventory.events.v1 inventory.catalog.v1 inventory.commands.v1 checkout.orders.v1; do
  ensure_topic "${topic}.dlq" 3 30 delete
done
