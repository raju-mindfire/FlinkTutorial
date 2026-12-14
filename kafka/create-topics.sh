#!/usr/bin/env bash
# Creates the page-views topic (idempotent) and re-applies its config every start,
# so the 5h retention holds even if the topic was created earlier with other settings.
set -euo pipefail

BIN=/opt/kafka/bin
BOOT="${KAFKA_BOOTSTRAP:-kafka:9092}"
TOPIC="${TOPIC:-page-views}"
PARTITIONS="${PARTITIONS:-3}"
RF="${REPLICATION_FACTOR:-1}"
RETENTION_MS="${RETENTION_MS:-18000000}"   # 5h

# segment.ms: retention only deletes *closed* segments. With the default 7-day segments a
# low-traffic topic would keep data far longer than 5h, so roll a segment every 15 min.
CONFIGS="retention.ms=${RETENTION_MS},segment.ms=900000,cleanup.policy=delete,unclean.leader.election.enable=false,min.insync.replicas=1"

echo "Creating topic ${TOPIC} (partitions=${PARTITIONS}, rf=${RF})"
"$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --create --if-not-exists \
  --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor "$RF"

"$BIN/kafka-configs.sh" --bootstrap-server "$BOOT" --alter \
  --entity-type topics --entity-name "$TOPIC" --add-config "$CONFIGS"

"$BIN/kafka-topics.sh" --bootstrap-server "$BOOT" --describe --topic "$TOPIC"
echo "Topic ready."
