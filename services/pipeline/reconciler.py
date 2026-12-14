"""Batch reconciler - runs every 10 minutes (on :00, :10, :20 ...).

Flink's live numbers can drift from the truth: events later than the allowed lateness are dropped,
a job restart loses in-flight window state, a sink write can fail. This job recomputes those minutes
from the raw logs in MongoDB and overwrites the metrics in MongoDB and Redis.

Each run:
  1. takes raw_logs ingested since the previous run (the last ~10 min of data);
  2. finds every event-time minute those logs touch (late events touch old minutes too);
  3. recomputes ALL buckets of those minutes from every raw log of that minute, using the same
     validation rules as Flink;
  4. writes the result as authoritative (reconciled=true) and deletes buckets that should not exist;
  5. logs what it corrected in reconciler_runs.

Usage:
  python -m pipeline.reconciler                  # scheduler loop
  python -m pipeline.reconciler --once           # one run now
  python -m pipeline.reconciler --once --since-minutes 120   # rebuild the last 2h of ingested data
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import threading
import time
from datetime import datetime, timedelta

from pymongo import ReplaceOne

from . import metrics
from .common import config, stores
from .common.codec import round2
from .common.validation import from_ms, minute_of, to_ms, validate

log = logging.getLogger("reconciler")

STATE_ID = "reconciler"
SAFETY_LAG = timedelta(seconds=30)     # don't read the archiver's in-flight batch
# 1-min window + 10 s out-of-orderness + 120 s allowed lateness (Flink JobConfig) + margin
FLINK_SETTLE = timedelta(seconds=int(os.environ.get("FLINK_SETTLE_SEC", "240")))
MINUTES_PER_CHUNK = 30
_stop = threading.Event()


def _same(old: dict | None, new: dict) -> bool:
    if old is None:
        return False
    if old["count"] != new["count"] or abs(old["priceSum"] - round2(new["priceSum"])) > 0.011:
        return False
    return {(u["id"], u["count"]) for u in old.get("users", [])} == {(u["id"], u["count"]) for u in new["users"]}


def reconcile_minutes(minutes: list[datetime], stats: dict) -> None:
    d = stores.db()
    r = stores.rds()
    minute_ms_set = {to_ms(m) for m in minutes}

    events = []
    for doc in d.raw_logs.find({"idx.eventMinute": {"$in": minutes}}, {"rawText": 1, "kafka.timestamp": 1}):
        res = validate(doc.get("rawText"), doc["_id"], to_ms(doc["kafka"]["timestamp"]))
        if res.valid and minute_of(res.event["eventTimeMs"]) in minute_ms_set:
            events.append(res.event)
    stats["eventsScanned"] += len(events)

    fresh = metrics.aggregate(events)
    existing = {doc["_id"]: doc for doc in d.property_minute_metrics.find({"minute": {"$in": minutes}})}

    now = stores.utcnow()
    now_ms = to_ms(now)
    ops = []
    pipe = r.pipeline(transaction=False)

    for (pid, page, mms), b in fresh.items():
        bid = metrics.bucket_id(pid, page, mms)
        old = existing.pop(bid, None)
        if old is None:
            stats["created"] += 1
        elif not _same(old, b):
            stats["corrected"] += 1
            stats["countDelta"] += b["count"] - old["count"]
            stale = {u["id"] for u in old.get("users", [])} - {u["id"] for u in b["users"]}
            metrics.redis_remove_users(pipe, pid, page, mms, stale)
        else:
            stats["unchanged"] += 1
        doc = metrics.mongo_doc(b, "reconciler", True, now)
        if old is not None:
            doc["previous"] = {"count": old["count"], "source": old.get("source")}
        ops.append(ReplaceOne({"_id": bid}, doc, upsert=True))
        metrics.redis_upsert(pipe, b, "reconcile", "reconciler", now_ms)

    # Buckets that exist but have no valid raw events behind them.
    for bid, old in existing.items():
        if old["count"] == 0:
            continue                      # already emptied by an earlier run
        stats["deleted"] += 1
        stats["countDelta"] -= old["count"]
        mms = to_ms(old["minute"])
        metrics.redis_delete_bucket(pipe, old["propertyId"], old["page"], mms,
                                    [u["id"] for u in old.get("users", [])])
        ops.append(ReplaceOne({"_id": bid}, {
            "propertyId": old["propertyId"], "page": old["page"], "minute": old["minute"], "count": 0,
            "priceSum": 0.0, "priceMin": 0.0, "priceMax": 0.0, "avgPrice": 0.0, "users": [],
            "source": "reconciler", "reconciled": True, "updatedAt": now,
            "previous": {"count": old["count"], "source": old.get("source")}}, upsert=True))

    if ops:
        d.property_minute_metrics.bulk_write(ops, ordered=False)
    pipe.execute()


def run_once(since_minutes: int | None = None) -> dict:
    d = stores.db()
    started = stores.utcnow()
    upper = started - SAFETY_LAG
    state = d.job_state.find_one({"_id": STATE_ID}) or {}
    if since_minutes is not None:
        lower = upper - timedelta(minutes=since_minutes)
    else:
        lower = state.get("lastUpper") or (upper - timedelta(minutes=10))

    touched = sorted(m for m in d.raw_logs.distinct(
        "idx.eventMinute", {"ingestedAt": {"$gte": lower, "$lt": upper}, "idx.valid": True}) if m)
    # Only minutes Flink has finished with (window end + out-of-orderness + allowed lateness).
    # Reconciling an open minute would freeze a partial count, because reconciled buckets are not
    # overwritten by Flink. Open minutes are deferred: the next run starts no later than their logs.
    settled_before = started - FLINK_SETTLE
    minutes = [m for m in touched if m < settled_before]
    deferred = [m for m in touched if m >= settled_before]
    next_lower = upper
    if deferred:
        first = d.raw_logs.find_one({"ingestedAt": {"$gte": lower, "$lt": upper}, "idx.eventMinute": {"$in": deferred}},
                                    {"ingestedAt": 1}, sort=[("ingestedAt", 1)])
        if first:
            next_lower = min(upper, first["ingestedAt"])
    new_logs = d.raw_logs.count_documents({"ingestedAt": {"$gte": lower, "$lt": upper}})

    stats = {"eventsScanned": 0, "created": 0, "corrected": 0, "unchanged": 0, "deleted": 0, "countDelta": 0}
    for i in range(0, len(minutes), MINUTES_PER_CHUNK):
        reconcile_minutes(minutes[i:i + MINUTES_PER_CHUNK], stats)

    finished = stores.utcnow()
    run = {
        "startedAt": started, "finishedAt": finished,
        "durationMs": int((finished - started).total_seconds() * 1000),
        "window": {"ingestedFrom": lower, "ingestedTo": upper},
        "rawLogsInWindow": new_logs, "minutesRecomputed": len(minutes), "minutesDeferred": len(deferred),
        "oldestMinute": minutes[0] if minutes else None, "newestMinute": minutes[-1] if minutes else None,
        **stats,
    }
    d.reconciler_runs.insert_one(run)
    if since_minutes is None:
        d.job_state.update_one({"_id": STATE_ID}, {"$set": {"lastUpper": next_lower, "lastRunAt": finished}},
                               upsert=True)
    stores.rds().hset("stats:reconciler", mapping={
        "lastRunAt": finished.isoformat(), "rawLogs": new_logs, "minutes": len(minutes),
        "created": stats["created"], "corrected": stats["corrected"], "deleted": stats["deleted"],
        "unchanged": stats["unchanged"], "countDelta": stats["countDelta"], "durationMs": run["durationMs"],
    })
    log.info("run done: %d raw logs, %d minutes (%d deferred), created=%d corrected=%d deleted=%d unchanged=%d delta=%+d (%d ms)",
             new_logs, len(minutes), len(deferred), stats["created"], stats["corrected"], stats["deleted"], stats["unchanged"],
             stats["countDelta"], run["durationMs"])
    return run


def hydrate_redis_if_empty() -> None:
    """After a Redis data loss, copy the last 25h of buckets from MongoDB back into Redis."""
    r = stores.rds()
    if r.exists("meta:hydrated"):
        return
    d = stores.db()
    since = stores.utcnow() - timedelta(seconds=config.METRICS_TTL_SEC)
    now_ms = to_ms(stores.utcnow())
    n = 0
    pipe = r.pipeline(transaction=False)
    for doc in d.property_minute_metrics.find({"minute": {"$gte": since}, "count": {"$gt": 0}}):
        b = metrics.bucket_from_mongo(doc)
        mode = "reconcile" if doc.get("reconciled") else "stream"
        metrics.redis_upsert(pipe, b, mode, doc.get("source", "mongo"), now_ms)
        n += 1
        if n % 500 == 0:
            pipe.execute()
    pipe.execute()
    r.set("meta:hydrated", stores.utcnow().isoformat())
    log.info("hydrated Redis with %d buckets from MongoDB", n)


def _next_boundary(every_min: int) -> float:
    now = time.time()
    step = every_min * 60
    return (now // step + 1) * step


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--since-minutes", type=int)
    args = ap.parse_args()

    stores.ensure_indexes()
    hydrate_redis_if_empty()
    if args.once:
        run_once(args.since_minutes)
        return

    every = int(os.environ.get("RECONCILE_EVERY_MINUTES", "10"))
    signal.signal(signal.SIGTERM, lambda *_: _stop.set())
    signal.signal(signal.SIGINT, lambda *_: _stop.set())
    log.info("reconciler scheduled every %d minutes", every)
    while not _stop.is_set():
        wait = _next_boundary(every) - time.time()
        log.info("next run in %.0f s", wait)
        if _stop.wait(wait):
            break
        try:
            hydrate_redis_if_empty()
            run_once()
        except Exception:
            log.exception("reconciler run failed; will retry next interval")


if __name__ == "__main__":
    main()
