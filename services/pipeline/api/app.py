"""Dashboard API.

Hot path: everything the dashboard polls is read from Redis (minute buckets, user/day activity,
recent events), and computed responses are cached in Redis for a few seconds, so MongoDB is not hit
every second. MongoDB is used only for single-event lookups (on click), the run history, and as a
fallback when Redis has no data for the requested range.
"""
from __future__ import annotations

import json
import time
from collections import defaultdict
from datetime import date as date_cls, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Literal

from functools import lru_cache

from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from ..common import config, stores
from ..common.codec import decompress, round2
from ..common.validation import format_time, from_ms, minute_of, to_ms, validate

app = FastAPI(title="PropertyStream API")
STATIC = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=STATIC), name="static")

MIN = 60_000
HOUR = 3_600_000
PAGES = ("List", "Room")


# ----------------------------------------------------------------- helpers
def _now_ms() -> int:
    return int(time.time() * 1000)


def cached(key: str, ttl: int, compute: Callable[[], dict]) -> dict:
    """Short-lived response cache in Redis: many dashboards polling = one computation per ttl."""
    r = stores.rds()
    hit = r.get(f"cache:{key}")
    if hit:
        return json.loads(hit)
    value = compute()
    r.set(f"cache:{key}", json.dumps(value, default=str), ex=ttl)
    return value


def minute_range(start_ms: int, end_ms: int) -> list[int]:
    """Minute starts in [start, end)."""
    first = minute_of(start_ms)
    if first < start_ms:
        first += MIN
    return list(range(first, end_ms, MIN))


def window(minutes: int) -> tuple[int, int]:
    end = minute_of(_now_ms()) + MIN          # include the current (still open) minute
    return end - minutes * MIN, end


def load_buckets(pid: int, page: str, start_ms: int, end_ms: int) -> tuple[list[dict], str]:
    """Minute buckets for one property/page from Redis; MongoDB if Redis has none for the range."""
    mins = minute_range(start_ms, end_ms)
    pipe = stores.rds().pipeline(transaction=False)
    for m in mins:
        pipe.hget(f"pm:{m}", f"{pid}|{page}")
    out = [decompress(b) for b in pipe.execute() if b]
    if out:
        return out, "redis"
    docs = stores.db().property_minute_metrics.find(
        {"propertyId": pid, "page": page, "minute": {"$gte": from_ms(start_ms), "$lt": from_ms(end_ms)},
         "count": {"$gt": 0}})
    return [{
        "minuteMs": to_ms(d["minute"]), "count": d["count"], "priceSum": d["priceSum"],
        "priceMin": d["priceMin"], "priceMax": d["priceMax"], "source": d.get("source"),
        "users": [{"id": u["id"], "name": u["name"], "count": u["count"], "lastSeenMs": to_ms(u["lastSeen"])}
                  for u in d.get("users", [])],
    } for d in docs], "mongo"


# ----------------------------------------------------------------- pages
@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/health")
def health():
    stores.rds().ping()
    stores.db().command("ping")
    return {"ok": True}


@app.get("/api/stats")
def stats():
    r = stores.rds()
    counters = {k.decode(): int(v) for k, v in r.hgetall("stats:counters").items()}
    reasons = {k.decode(): int(v) for k, v in r.hgetall("stats:invalid_reasons").items()}
    recon = {k.decode(): v.decode() for k, v in r.hgetall("stats:reconciler").items()}
    return {"counters": counters, "invalidReasons": reasons, "reconciler": recon}


# 1. Every property's views in the last hour (List + Room)
@app.get("/api/properties")
def properties(minutes: int = Query(60, ge=1, le=1440)):
    def compute():
        start, end = window(minutes)
        mins = minute_range(start, end)
        pipe = stores.rds().pipeline(transaction=False)
        for m in mins:
            pipe.hgetall(f"pc:{m}")
        totals: dict[int, dict] = {}
        source = "redis"
        found = False
        for h in pipe.execute():
            for field, count in h.items():
                found = True
                pid_s, page = field.decode().split("|")
                t = totals.setdefault(int(pid_s), {"propertyId": int(pid_s), "List": 0, "Room": 0})
                t[page] += int(count)
        if not found:      # Redis empty (e.g. just restarted) - read the persistent copy
            source = "mongo"
            for row in stores.db().property_minute_metrics.aggregate([
                {"$match": {"minute": {"$gte": from_ms(start), "$lt": from_ms(end)}, "count": {"$gt": 0}}},
                {"$group": {"_id": {"p": "$propertyId", "g": "$page"}, "n": {"$sum": "$count"}}},
            ]):
                pid = row["_id"]["p"]
                t = totals.setdefault(pid, {"propertyId": pid, "List": 0, "Room": 0})
                t[row["_id"]["g"]] += row["n"]
        rows = [{**t, "total": t["List"] + t["Room"]} for t in totals.values()]
        rows.sort(key=lambda t: (-t["total"], t["propertyId"]))
        return {"from": format_time(start), "to": format_time(end), "minutes": minutes, "source": source,
                "totalViews": sum(t["total"] for t in rows), "properties": rows}
    return cached(f"properties:{minutes}", 3, compute)


# 2. One property: List vs Room totals
@app.get("/api/properties/{pid}")
def property_summary(pid: int, minutes: int = Query(60, ge=1, le=1440)):
    def compute():
        start, end = window(minutes)
        mins = minute_range(start, end)
        pipe = stores.rds().pipeline(transaction=False)
        for m in mins:
            pipe.hmget(f"pc:{m}", f"{pid}|List", f"{pid}|Room")
        lst = room = 0
        for a, b in pipe.execute():
            lst += int(a or 0)
            room += int(b or 0)
        source = "redis"
        if lst == 0 and room == 0:
            source = "mongo"
            for row in stores.db().property_minute_metrics.aggregate([
                {"$match": {"propertyId": pid, "minute": {"$gte": from_ms(start), "$lt": from_ms(end)}}},
                {"$group": {"_id": "$page", "n": {"$sum": "$count"}}},
            ]):
                if row["_id"] == "List":
                    lst = row["n"]
                elif row["_id"] == "Room":
                    room = row["n"]
        return {"propertyId": pid, "minutes": minutes, "from": format_time(start), "to": format_time(end),
                "List": lst, "Room": room, "total": lst + room, "source": source}
    return cached(f"property:{pid}:{minutes}", 3, compute)


# 3. Expanded section: who opened it + average price over time (minute or hour bars)
@app.get("/api/properties/{pid}/pages/{page}")
def property_page(pid: int, page: Literal["List", "Room"], interval: Literal["minute", "hour"] = "minute"):
    def compute():
        step, span = (MIN, 60 * MIN) if interval == "minute" else (HOUR, 24 * HOUR)
        end = (minute_of(_now_ms()) // step) * step + step
        start = end - span
        buckets, source = load_buckets(pid, page, start, end)

        series: dict[int, dict] = {t: {"t": t, "count": 0, "priceSum": 0.0, "min": None, "max": None}
                                   for t in range(start, end, step)}
        users: dict[int, dict] = {}
        for b in buckets:
            s = series[(b["minuteMs"] // step) * step]
            s["count"] += b["count"]
            s["priceSum"] += b["priceSum"]
            s["min"] = b["priceMin"] if s["min"] is None else min(s["min"], b["priceMin"])
            s["max"] = b["priceMax"] if s["max"] is None else max(s["max"], b["priceMax"])
            for u in b["users"]:
                agg = users.setdefault(u["id"], {"id": u["id"], "name": u["name"], "count": 0, "lastSeenMs": 0})
                agg["count"] += u["count"]
                if u["lastSeenMs"] >= agg["lastSeenMs"]:
                    agg["lastSeenMs"], agg["name"] = u["lastSeenMs"], u["name"]
        points = [{"t": format_time(s["t"]), "tMs": s["t"], "count": s["count"],
                   "avgPrice": round2(s["priceSum"] / s["count"]) if s["count"] else None,
                   "minPrice": s["min"], "maxPrice": s["max"]} for s in series.values()]
        ulist = sorted(users.values(), key=lambda u: (-u["count"], u["id"]))
        for u in ulist:
            u["lastSeen"] = format_time(u["lastSeenMs"])
        return {"propertyId": pid, "page": page, "interval": interval, "from": format_time(start),
                "to": format_time(end), "source": source, "total": sum(p["count"] for p in points),
                "series": points, "users": ulist}
    return cached(f"pp:{pid}:{page}:{interval}", 5, compute)


# 4. Users: distinct properties visited per user on a date
@app.get("/api/users")
def users(day: str | None = Query(None, alias="date", description="YYYY-MM-DD (UTC), default today")):
    try:
        d = date_cls.fromisoformat(day) if day else datetime.now(timezone.utc).date()
    except ValueError:
        raise HTTPException(400, "date must be YYYY-MM-DD")
    ds = d.isoformat()

    def compute():
        r = stores.rds()
        uids = sorted(int(x) for x in r.smembers(f"ud:{ds}:users"))
        rows = []
        source = "redis"
        if uids:
            pipe = r.pipeline(transaction=False)
            for uid in uids:
                pipe.hgetall(f"ud:{ds}:{uid}")
            names = r.hmget("users:names", uids)
            for uid, name, h in zip(uids, names, pipe.execute()):
                per: dict[int, dict] = {}
                first = last = None
                for field, cnt in h.items():
                    pid_s, page, m = field.decode().split("|")
                    p = per.setdefault(int(pid_s), {"propertyId": int(pid_s), "List": 0, "Room": 0})
                    p[page] += int(cnt)
                    m = int(m)
                    first = m if first is None else min(first, m)
                    last = m if last is None else max(last, m)
                if per:
                    rows.append(_user_row(uid, name.decode() if name else "Unknown", per, first, last))
        else:
            source = "mongo"
            start = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
            agg: dict[int, dict] = defaultdict(lambda: {"per": {}, "name": "Unknown", "first": None, "last": None})
            for row in stores.db().property_minute_metrics.aggregate([
                {"$match": {"minute": {"$gte": start, "$lt": start + timedelta(days=1)}, "count": {"$gt": 0}}},
                {"$unwind": "$users"},
                {"$group": {"_id": {"u": "$users.id", "p": "$propertyId", "g": "$page"},
                            "n": {"$sum": "$users.count"}, "name": {"$last": "$users.name"},
                            "first": {"$min": "$minute"}, "last": {"$max": "$minute"}}},
            ]):
                a = agg[row["_id"]["u"]]
                a["name"] = row["name"]
                p = a["per"].setdefault(row["_id"]["p"], {"propertyId": row["_id"]["p"], "List": 0, "Room": 0})
                p[row["_id"]["g"]] += row["n"]
                f, l = to_ms(row["first"]), to_ms(row["last"])
                a["first"] = f if a["first"] is None else min(a["first"], f)
                a["last"] = l if a["last"] is None else max(a["last"], l)
            rows = [_user_row(uid, a["name"], a["per"], a["first"], a["last"]) for uid, a in agg.items()]
        rows.sort(key=lambda u: (-u["distinctProperties"], -u["visits"], u["userId"]))
        return {"date": ds, "source": source, "users": rows}
    return cached(f"users:{ds}", 5, compute)


def _user_row(uid: int, name: str, per: dict, first: int | None, last: int | None) -> dict:
    props = sorted(({**p, "total": p["List"] + p["Room"]} for p in per.values()),
                   key=lambda p: (-p["total"], p["propertyId"]))
    return {"userId": uid, "name": name, "distinctProperties": len(props),
            "visits": sum(p["total"] for p in props),
            "firstSeen": format_time(first) if first is not None else None,
            "lastSeen": format_time(last + MIN - 1) if last is not None else None,
            "properties": props}


# 5. Drill-down: the events behind a row (standardized JSON, newest first)
@app.get("/api/events")
def events(propertyId: int | None = None, userId: int | None = None, page: Literal["List", "Room"] | None = None,
           fromMs: int | None = None, toMs: int | None = None, limit: int = Query(50, ge=1, le=500)):
    if propertyId is None and userId is None:
        raise HTTPException(400, "propertyId or userId is required")
    key = f"ev:p:{propertyId}" if propertyId is not None else f"ev:u:{userId}"

    def keep(e: dict) -> bool:
        return ((propertyId is None or e["propertyId"] == propertyId)
                and (userId is None or e["userId"] == userId)
                and (page is None or e["page"] == page)
                and (fromMs is None or e["eventTimeMs"] >= fromMs)
                and (toMs is None or e["eventTimeMs"] < toMs))

    out = [e for e in (decompress(b) for b in stores.rds().lrange(key, 0, -1)) if keep(e)]
    source = "redis"
    if len(out) < limit:
        # Older than the hot list (or Redis was reset): read the raw logs and standardize them.
        q: dict = {"idx.valid": True}
        if propertyId is not None:
            q["idx.propertyId"] = propertyId
        if userId is not None:
            q["idx.userId"] = userId
        if page is not None:
            q["idx.page"] = page
        if fromMs is not None or toMs is not None:
            q["idx.eventTime"] = {k: from_ms(v) for k, v in (("$gte", fromMs), ("$lt", toMs)) if v is not None}
        seen = {e["eventId"] for e in out}
        for doc in stores.db().raw_logs.find(q, {"rawText": 1, "kafka.timestamp": 1}).sort(
                "idx.eventTime", -1).limit(limit):
            if doc["_id"] in seen:
                continue
            res = validate(doc["rawText"], doc["_id"], to_ms(doc["kafka"]["timestamp"]))
            if res.valid:
                out.append(res.event)
                source = "redis+mongo"
    out.sort(key=lambda e: -e["eventTimeMs"])
    return {"source": source, "events": out[:limit]}


@app.get("/api/events/{event_id}")
def event_detail(event_id: str):
    """Exact JSON as received (MongoDB raw_logs) next to its standardized form. Called on click only."""
    raw = stores.db().raw_logs.find_one({"_id": event_id})
    if raw is None:
        inv = stores.db().invalid_events.find_one({"_id": event_id})
        if inv is None:
            raise HTTPException(404, "event not found")
        return {"eventId": event_id, "rawText": inv["raw"], "standardized": None, "invalidReason": inv["reason"]}
    res = validate(raw["rawText"], event_id, to_ms(raw["kafka"]["timestamp"]))
    return {
        "eventId": event_id,
        "rawText": raw["rawText"],
        "payload": raw.get("payload"),
        "kafka": {**raw["kafka"], "timestamp": raw["kafka"]["timestamp"].isoformat()},
        "ingestedAt": raw["ingestedAt"].isoformat(),
        "standardized": res.event,
        "invalidReason": res.reason,
    }


# ----------------------------------------------------------------- publish (Postman / curl -> Kafka)
@lru_cache(maxsize=1)
def _producer() -> Producer:
    return Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True})


def _publish_all(messages: list[str]) -> list[dict]:
    results: list[dict] = [{} for _ in messages]

    def on_delivery(i):
        def cb(err, msg):
            if err is not None:
                results[i] = {"error": str(err)}
                return
            eid = f"{msg.partition()}-{msg.offset()}"
            _, ts = msg.timestamp()
            res = validate(messages[i], eid, ts)        # same rules Flink applies
            results[i] = {
                "eventId": eid, "partition": msg.partition(), "offset": msg.offset(),
                "kafkaTimestamp": format_time(ts),
                "willBeCounted": res.valid,
                "rejectReason": res.reason,
                "standardized": res.event,
            }
        return cb

    p = _producer()
    for i, text in enumerate(messages):
        key = None
        try:
            obj = json.loads(text)
            if isinstance(obj, dict) and obj.get("PropertyId") is not None:
                key = str(obj["PropertyId"]).encode()
        except ValueError:
            pass
        p.produce(config.KAFKA_TOPIC, value=text.encode("utf-8"), key=key, on_delivery=on_delivery(i))
    remaining = p.flush(15)
    if remaining:
        raise HTTPException(503, f"Kafka did not acknowledge {remaining} message(s) in time")
    return results


@app.post("/api/publish")
async def publish(request: Request):
    """Publish the request body to the Kafka topic exactly as sent (not validated here, so you can
    also test how bad events are rejected). A JSON array publishes each element as its own event.
    Each result says whether the pipeline will count the event and, if not, why."""
    text = (await request.body()).decode("utf-8", errors="replace")
    if not text.strip():
        raise HTTPException(400, "empty body")
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = None
    messages = [json.dumps(x) for x in parsed] if isinstance(parsed, list) else [text]
    if not messages:
        raise HTTPException(400, "empty array")
    if len(messages) > 1000:
        raise HTTPException(413, "at most 1000 events per request")
    results = await run_in_threadpool(_publish_all, messages)
    return {"topic": config.KAFKA_TOPIC, "published": sum(1 for r in results if "eventId" in r),
            "results": results}


@app.get("/api/invalid")
def invalid(limit: int = Query(20, ge=1, le=200)):
    def compute():
        docs = stores.db().invalid_events.find().sort("detectedAt", -1).limit(limit)
        return {"events": [{"eventId": d["_id"], "reason": d["reason"], "raw": d["raw"],
                            "detectedAt": d["detectedAt"].isoformat()} for d in docs]}
    return cached(f"invalid:{limit}", 5, compute)


@app.get("/api/reconciler/runs")
def reconciler_runs(limit: int = Query(10, ge=1, le=100)):
    def compute():
        runs = []
        for d in stores.db().reconciler_runs.find().sort("startedAt", -1).limit(limit):
            d["_id"] = str(d["_id"])
            for k in ("startedAt", "finishedAt", "oldestMinute", "newestMinute"):
                if d.get(k):
                    d[k] = d[k].isoformat()
            d["window"] = {k: v.isoformat() for k, v in d["window"].items()}
            runs.append(d)
        return {"runs": runs}
    return cached(f"runs:{limit}", 10, compute)
