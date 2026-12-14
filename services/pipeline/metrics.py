"""Bucket aggregation + writes shared by the reconciler (and its Redis hydration)."""
from __future__ import annotations

from datetime import datetime
from typing import Iterable

from .common import config, stores
from .common.codec import compress, round2
from .common.validation import format_time, from_ms, minute_of


def bucket_id(pid: int, page: str, minute_ms: int) -> str:
    return f"{pid}|{page}|{minute_ms}"


def aggregate(events: Iterable[dict]) -> dict[tuple, dict]:
    """Standardized events -> {(pid, page, minuteMs): bucket} using the same rules as the Flink windows."""
    out: dict[tuple, dict] = {}
    for e in events:
        key = (e["propertyId"], e["page"], minute_of(e["eventTimeMs"]))
        b = out.get(key)
        if b is None:
            b = out[key] = {"propertyId": key[0], "page": key[1], "minuteMs": key[2], "count": 0,
                            "priceSum": 0.0, "priceMin": float("inf"), "priceMax": float("-inf"), "_users": {}}
        b["count"] += 1
        b["priceSum"] += e["price"]
        b["priceMin"] = min(b["priceMin"], e["price"])
        b["priceMax"] = max(b["priceMax"], e["price"])
        u = b["_users"].setdefault(e["userId"], {"id": e["userId"], "name": e["userName"], "count": 0, "lastSeenMs": 0})
        u["count"] += 1
        if e["eventTimeMs"] >= u["lastSeenMs"]:
            u["lastSeenMs"] = e["eventTimeMs"]
            u["name"] = e["userName"]
    for b in out.values():
        b["users"] = sorted(b.pop("_users").values(), key=lambda u: (-u["count"], u["id"]))
    return out


def bucket_json(b: dict, source: str, updated_ms: int) -> dict:
    """Same shape as Codec.bucketJson in the Flink job."""
    return {
        "propertyId": b["propertyId"], "page": b["page"], "minuteMs": b["minuteMs"],
        "minute": format_time(b["minuteMs"]), "count": b["count"],
        "priceSum": round2(b["priceSum"]), "priceMin": round2(b["priceMin"]), "priceMax": round2(b["priceMax"]),
        "avgPrice": round2(b["priceSum"] / b["count"]) if b["count"] else 0.0,
        "users": [{"id": u["id"], "name": u["name"], "count": u["count"], "lastSeenMs": u["lastSeenMs"]}
                  for u in b["users"]],
        "source": source, "updatedAtMs": updated_ms,
    }


def mongo_doc(b: dict, source: str, reconciled: bool, now: datetime) -> dict:
    return {
        "_id": bucket_id(b["propertyId"], b["page"], b["minuteMs"]),
        "propertyId": b["propertyId"], "page": b["page"], "minute": from_ms(b["minuteMs"]),
        "count": b["count"], "priceSum": round2(b["priceSum"]), "priceMin": round2(b["priceMin"]),
        "priceMax": round2(b["priceMax"]),
        "avgPrice": round2(b["priceSum"] / b["count"]) if b["count"] else 0.0,
        "users": [{"id": u["id"], "name": u["name"], "count": u["count"], "lastSeen": from_ms(u["lastSeenMs"])}
                  for u in b["users"]],
        "source": source, "reconciled": reconciled, "updatedAt": now,
    }


def bucket_from_mongo(d: dict) -> dict:
    from .common.validation import to_ms
    return {
        "propertyId": d["propertyId"], "page": d["page"], "minuteMs": to_ms(d["minute"]),
        "count": d["count"], "priceSum": d["priceSum"], "priceMin": d["priceMin"], "priceMax": d["priceMax"],
        "users": [{"id": u["id"], "name": u["name"], "count": u["count"], "lastSeenMs": to_ms(u["lastSeen"])}
                  for u in d.get("users", [])],
    }


def redis_upsert(pipe, b: dict, mode: str, source: str, now_ms: int) -> None:
    """Queue the shared Lua upsert on a pipeline (mode 'reconcile' marks the bucket as owned by the reconciler)."""
    date = format_time(b["minuteMs"])[:10]
    args = [b["minuteMs"], f'{b["propertyId"]}|{b["page"]}', compress(bucket_json(b, source, now_ms)), b["count"],
            mode, config.METRICS_TTL_SEC, config.USER_DAY_TTL_SEC, date]
    for u in b["users"]:
        args += [u["id"], u["name"], u["count"]]
    stores.upsert_script()(keys=[], args=args, client=pipe)


def redis_remove_users(pipe, pid: int, page: str, minute_ms: int, user_ids: Iterable[int]) -> None:
    date = format_time(minute_ms)[:10]
    for uid in user_ids:
        pipe.hdel(f"ud:{date}:{uid}", f"{pid}|{page}|{minute_ms}")


def redis_delete_bucket(pipe, pid: int, page: str, minute_ms: int, user_ids: Iterable[int]) -> None:
    field = f"{pid}|{page}"
    pipe.hdel(f"pm:{minute_ms}", field)
    pipe.hdel(f"pc:{minute_ms}", field)
    pipe.hset(f"pmr:{minute_ms}", field, 1)
    pipe.expire(f"pmr:{minute_ms}", config.METRICS_TTL_SEC)
    redis_remove_users(pipe, pid, page, minute_ms, user_ids)
