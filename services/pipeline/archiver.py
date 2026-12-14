"""Kafka -> MongoDB raw_logs, payload stored as-is.

Each document:
  _id        "{partition}-{offset}"  (idempotent: replays after a crash never duplicate)
  rawText    the exact message text
  payload    the parsed JSON (or null if it was not JSON), untouched
  kafka      topic / partition / offset / timestamp
  ingestedAt when it reached MongoDB - the reconciler selects its work by this
  idx        lookup hints derived with the shared validation rules (never replaces the payload)

Offsets are committed only after the batch is in MongoDB (at-least-once + idempotent _id = no loss, no dupes).
"""
from __future__ import annotations

import json
import logging
import signal

import bson
import bson.errors
from confluent_kafka import Consumer, KafkaError
from pymongo.errors import BulkWriteError

from .common import config, stores
from .common.validation import from_ms, minute_of, validate

log = logging.getLogger("archiver")
_running = True


def _stop(*_):
    global _running
    _running = False


def build_doc(msg, now):
    raw_bytes = msg.value() or b""
    raw_text = raw_bytes.decode("utf-8", errors="replace")
    try:
        payload = json.loads(raw_text)
        bson.encode({"p": payload})          # e.g. integers beyond int64 can't be stored as BSON
    except (ValueError, OverflowError, bson.errors.InvalidDocument):
        payload = None                       # rawText still holds the exact message
    _, ts = msg.timestamp()
    event_id = f"{msg.partition()}-{msg.offset()}"
    res = validate(raw_text, event_id, ts)
    if res.valid:
        e = res.event
        idx = {
            "valid": True,
            "propertyId": e["propertyId"],
            "userId": e["userId"],
            "page": e["page"],
            "eventTime": from_ms(e["eventTimeMs"]),
            "eventMinute": from_ms(minute_of(e["eventTimeMs"])),
        }
    else:
        idx = {"valid": False, "reason": res.reason}
    return {
        "_id": event_id,
        "rawText": raw_text,
        "payload": payload,
        "kafka": {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                  "timestamp": from_ms(ts), "key": msg.key().decode("utf-8", "replace") if msg.key() else None},
        "ingestedAt": now,
        "idx": idx,
    }


def main():
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    stores.ensure_indexes()
    raw_logs = stores.db().raw_logs
    r = stores.rds()

    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": "mongo-raw-archiver",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    consumer.subscribe([config.KAFKA_TOPIC])
    log.info("archiving %s -> %s.raw_logs", config.KAFKA_TOPIC, config.MONGO_DB)

    try:
        while _running:
            msgs = consumer.consume(num_messages=500, timeout=1.0)
            if not msgs:
                continue
            now = stores.utcnow()
            docs = []
            for m in msgs:
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log.warning("consume error: %s", m.error())
                    continue
                docs.append(build_doc(m, now))
            if docs:
                inserted = len(docs)
                try:
                    raw_logs.insert_many(docs, ordered=False)
                except BulkWriteError as bwe:
                    errors = bwe.details.get("writeErrors", [])
                    if any(e.get("code") != 11000 for e in errors):
                        raise
                    inserted -= len(errors)       # duplicates from a replay: already stored
                try:
                    r.hincrby("stats:counters", "archived", inserted)
                except Exception:                 # stats are best effort
                    log.debug("redis stats update failed", exc_info=True)
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()
        log.info("archiver stopped")


if __name__ == "__main__":
    main()
