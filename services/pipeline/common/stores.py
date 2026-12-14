"""MongoDB / Redis access, index setup and the shared Redis upsert script."""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import pymongo
import redis
from pymongo import MongoClient

from . import config

log = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def mongo() -> MongoClient:
    return MongoClient(config.MONGO_URI, tz_aware=True, serverSelectionTimeoutMS=10_000)


def db():
    return mongo()[config.MONGO_DB]


@lru_cache(maxsize=1)
def rds() -> redis.Redis:
    return redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, decode_responses=False,
                       socket_timeout=10, health_check_interval=30)


def ensure_indexes() -> None:
    d = db()
    d.raw_logs.create_index("ingestedAt")
    d.raw_logs.create_index("idx.eventMinute")
    d.raw_logs.create_index([("idx.propertyId", 1), ("idx.eventTime", -1)])
    d.raw_logs.create_index([("idx.userId", 1), ("idx.eventTime", -1)])
    d.property_minute_metrics.create_index("minute")
    d.property_minute_metrics.create_index([("propertyId", 1), ("page", 1), ("minute", 1)])
    d.property_minute_metrics.create_index([("users.id", 1), ("minute", 1)])
    d.invalid_events.create_index([("detectedAt", pymongo.DESCENDING)])
    d.reconciler_runs.create_index([("startedAt", pymongo.DESCENDING)])


def _find_contract(name: str) -> Path:
    here = Path(__file__).resolve()
    for parent in here.parents:
        p = parent / "contracts" / name
        if p.exists():
            return p
    raise FileNotFoundError(f"contracts/{name} not found above {here}")


@lru_cache(maxsize=1)
def upsert_script():
    """Shared with the Flink job (contracts/upsert_bucket.lua)."""
    return rds().register_script(_find_contract("upsert_bucket.lua").read_text(encoding="utf-8"))


def utcnow() -> datetime:
    return datetime.now(timezone.utc)
