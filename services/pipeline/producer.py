"""Demo traffic generator for the page-views topic.

Mostly well-formed events in the documented shape, plus on purpose:
  - formatting variants that standardization must fix (page case, price as string, padded names, empty UTCTime)
  - broken events that validation must reject   (INVALID_RATIO)
  - late events, 3-12 minutes old               (LATE_RATIO) - Flink drops them, the reconciler counts them
"""
from __future__ import annotations

import json
import logging
import math
import os
import random
import signal
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from .common import config

log = logging.getLogger("producer")
_running = True

FIRST = ["Aarav", "Diya", "Kabir", "Meera", "Rohan", "Isha", "Vikram", "Ananya", "Arjun", "Sara",
         "Nikhil", "Priya", "Dev", "Tara", "Kiran", "Leela", "Omar", "Nina", "Ravi", "Zoya",
         "Sam", "Maya", "Neel", "Ira", "Jay"]
LAST = ["Sharma", "Iyer", "Basu", "Khan", "Rao", "Mehta", "Das", "Nair", "Singh", "Ghosh"]


def _stop(*_):
    global _running
    _running = False


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


class World:
    def __init__(self, seed: int = 7):
        rnd = random.Random(seed)
        self.properties = [{"id": pid, "base": round(rnd.uniform(80, 600), 2)}
                           for pid in rnd.sample(range(10_000, 99_999), 40)]
        # a few popular properties, a long tail
        self.weights = [1 / (i + 1) ** 0.8 for i in range(len(self.properties))]
        self.users = [{"id": uid, "name": f"{rnd.choice(FIRST)} {rnd.choice(LAST)}"}
                      for uid in rnd.sample(range(100, 999), 30)]

    def price(self, prop: dict, page: str, now: datetime) -> float:
        # slow daily-ish drift so the avg-price charts have shape; rooms vary more than list prices
        minute = now.hour * 60 + now.minute
        drift = 1 + 0.08 * math.sin(minute / 17 + prop["id"] % 7)
        spread = random.uniform(0.9, 1.35) if page == "Room" else random.uniform(0.97, 1.03)
        return round(prop["base"] * drift * spread, 2)

    def event(self, now: datetime) -> dict:
        prop = random.choices(self.properties, self.weights)[0]
        user = random.choice(self.users)
        page = "List" if random.random() < 0.65 else "Room"
        return {
            "PropertyId": prop["id"],
            "Price": self.price(prop, page, now),
            "User": {"Id": user["id"], "Name": user["name"]},
            "UTCTime": iso(now),
            "Page": page,
        }


def messy(e: dict) -> dict:
    """Valid but non-standard formatting."""
    r = random.random()
    if r < 0.25:
        e["Page"] = e["Page"].lower()
    elif r < 0.45:
        e["Price"] = f'{e["Price"]:.3f}'
    elif r < 0.6:
        e["User"]["Name"] = f'  {e["User"]["Name"].lower()}  '
    elif r < 0.8:
        e["UTCTime"] = ""                       # falls back to the Kafka timestamp
    else:
        e["PropertyId"] = str(e["PropertyId"])
    return e


def broken(e: dict) -> str:
    kind = random.choice(["no_price", "neg_price", "bad_page", "bad_pid", "no_user", "bad_time", "not_json"])
    if kind == "no_price":
        e.pop("Price")
    elif kind == "neg_price":
        e["Price"] = -abs(e["Price"])
    elif kind == "bad_page":
        e["Page"] = random.choice(["Checkout", "Home", ""])
    elif kind == "bad_pid":
        e["PropertyId"] = random.choice(["abc", 0, None])
    elif kind == "no_user":
        e.pop("User")
    elif kind == "bad_time":
        e["UTCTime"] = "yesterday"
    else:
        return json.dumps(e)[:-7]               # truncated JSON
    return json.dumps(e)


def main():
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    rate = float(os.environ.get("EVENTS_PER_SECOND", "15"))
    invalid_ratio = float(os.environ.get("INVALID_RATIO", "0.04"))
    late_ratio = float(os.environ.get("LATE_RATIO", "0.03"))
    messy_ratio = float(os.environ.get("MESSY_RATIO", "0.15"))

    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "acks": "all",                    # durable: wait for all in-sync replicas
        "enable.idempotence": True,       # no duplicates on retry
        "linger.ms": 20,
        "compression.type": "lz4",
    })
    world = World()
    sent = 0
    log.info("producing ~%.1f events/s to %s", rate, config.KAFKA_TOPIC)
    tick = 0.1
    while _running:
        t0 = time.time()
        n = max(0, int(random.gauss(rate * tick, math.sqrt(rate * tick))))
        for _ in range(n):
            now = datetime.now(timezone.utc)
            e = world.event(now)
            key = str(e["PropertyId"]).encode()
            r = random.random()
            if r < invalid_ratio:
                value = broken(e)
            else:
                if r < invalid_ratio + late_ratio:
                    e["UTCTime"] = iso(now - timedelta(seconds=random.uniform(180, 720)))
                elif random.random() < messy_ratio:
                    e = messy(e)
                value = json.dumps(e)
            producer.produce(config.KAFKA_TOPIC, value=value.encode(), key=key)
            sent += 1
        producer.poll(0)
        if sent and sent % 1000 < n:
            log.info("sent %d events", sent)
        time.sleep(max(0.0, tick - (time.time() - t0)))
    producer.flush(10)
    log.info("producer stopped after %d events", sent)


if __name__ == "__main__":
    main()
