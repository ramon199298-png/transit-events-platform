#!/usr/bin/env bash
# Mirrors the topic catalogue provisioned in Azure by infra/terraform/stack/topics.tf
set -euo pipefail
BOOTSTRAP="${1:-localhost:9092}"
KT=/opt/kafka/bin/kafka-topics.sh

create() { # name partitions retention_ms
  $KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$1" \
      --partitions "$2" --replication-factor 1 --config retention.ms="$3"
}

DAY=86400000
create bus.location.v1        8  $((1 * DAY))
create trip.events.v1         4  $((3 * DAY))
create ticketing.events.v1    4  $((7 * DAY))
for svc in trip-service ticketing-service notification-service; do
  create "$svc.retry" 2 $((3 * DAY))
  create "$svc.dlq"   1 $((7 * DAY))
done
$KT --bootstrap-server "$BOOTSTRAP" --list
