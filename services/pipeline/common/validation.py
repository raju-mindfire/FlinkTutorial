"""Validation + standardization rules.

Mirror of flink-job/.../validation/Validator.java. Both are tested against
contracts/validation-cases.json - change them together.

Order of checks (first failure wins): JSON -> object -> PropertyId -> Price -> User -> Page -> UTCTime.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional

MAX_ID = 9_007_199_254_740_991
MAX_PRICE = Decimal("10000000")
MAX_FUTURE_SKEW_MS = 5 * 60 * 1000          # vs. the Kafka record timestamp

_DIGITS = re.compile(r"\d{1,16}", re.ASCII)
_DECIMAL = re.compile(r"\d+(\.\d+)?", re.ASCII)
_WS = re.compile(r"\s+", re.ASCII)
_TIME = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(Z|[+-]\d{2}:\d{2})?",
    re.ASCII,
)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class _Invalid(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass
class Result:
    event: Optional[dict] = None
    reason: Optional[str] = None

    @property
    def valid(self) -> bool:
        return self.event is not None


def format_time(ms: int) -> str:
    dt = EPOCH + timedelta(milliseconds=ms)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def to_ms(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return (dt - EPOCH) // timedelta(milliseconds=1)


def from_ms(ms: int) -> datetime:
    return EPOCH + timedelta(milliseconds=ms)


def _reject_constant(name: str):
    raise ValueError(f"non-standard JSON constant {name}")


def parse_json(raw: str) -> Any:
    """Floats become Decimal (exact, like Jackson's BigDecimal mode); NaN/Infinity are rejected like Jackson."""
    return json.loads(raw, parse_float=Decimal, parse_constant=_reject_constant)


def _field(obj: dict, name: str) -> Any:
    if name in obj:
        return obj[name]
    lname = name.lower()
    for k, v in obj.items():
        if isinstance(k, str) and k.lower() == lname:
            return v
    return None


def _parse_id(v: Any, what: str) -> int:
    if v is None:
        raise _Invalid(f"MISSING_{what}")
    if isinstance(v, bool):
        raise _Invalid(f"INVALID_{what}")
    if isinstance(v, int):
        n = v
    elif isinstance(v, Decimal):
        if not v.is_finite() or v != v.to_integral_value():
            raise _Invalid(f"INVALID_{what}")
        n = int(v)
    elif isinstance(v, str) and _DIGITS.fullmatch(v.strip()):
        n = int(v.strip())
    else:
        raise _Invalid(f"INVALID_{what}")
    if n <= 0 or n > MAX_ID:
        raise _Invalid(f"INVALID_{what}")
    return n


def _parse_price(v: Any) -> float:
    if v is None:
        raise _Invalid("MISSING_PRICE")
    if isinstance(v, bool):
        raise _Invalid("INVALID_PRICE")
    if isinstance(v, (int, Decimal)):
        p = Decimal(v)
    elif isinstance(v, str) and _DECIMAL.fullmatch(v.strip()):
        p = Decimal(v.strip())
    else:
        raise _Invalid("INVALID_PRICE")
    if not p.is_finite() or p < 0 or p > MAX_PRICE:
        raise _Invalid("INVALID_PRICE")
    return float(p.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _parse_name(v: Any) -> str:
    if not isinstance(v, str):
        return "Unknown"
    s = _WS.sub(" ", v.strip())
    return s or "Unknown"


def _parse_page(v: Any) -> str:
    if v is None:
        raise _Invalid("MISSING_PAGE")
    if not isinstance(v, str):
        raise _Invalid("UNKNOWN_PAGE")
    s = v.strip().lower()
    if s == "list":
        return "List"
    if s == "room":
        return "Room"
    raise _Invalid("UNKNOWN_PAGE")


def _parse_time(v: Any) -> Optional[int]:
    """Epoch millis, or None when absent/blank (caller falls back to the Kafka timestamp)."""
    if v is None:
        return None
    if isinstance(v, str) and v.strip() == "":
        return None
    if isinstance(v, int) and not isinstance(v, bool):
        return v if v >= 100_000_000_000 else v * 1000          # ms vs. seconds
    if not isinstance(v, str):
        raise _Invalid("INVALID_UTC_TIME")
    m = _TIME.fullmatch(v.strip())
    if not m:
        raise _Invalid("INVALID_UTC_TIME")
    y, mo, d, h, mi, s, frac, zone = m.groups()
    millis = int(((frac or "") + "000")[:3])
    try:
        if zone is None or zone == "Z":
            tz = timezone.utc
        else:
            sign = -1 if zone[0] == "-" else 1
            oh, om = int(zone[1:3]), int(zone[4:6])
            if oh > 18 or om > 59 or (oh == 18 and om > 0):
                raise ValueError("offset out of range")
            tz = timezone(sign * timedelta(hours=oh, minutes=om))
        dt = datetime(int(y), int(mo), int(d), int(h), int(mi), int(s or 0), millis * 1000, tzinfo=tz)
    except ValueError:
        raise _Invalid("INVALID_UTC_TIME")
    return to_ms(dt)


def validate(raw: str | bytes | None, event_id: str, kafka_timestamp_ms: int) -> Result:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    try:
        root = parse_json(raw or "")
    except (ValueError, RecursionError):
        return Result(reason="INVALID_JSON")
    if not isinstance(root, dict):
        return Result(reason="NOT_AN_OBJECT")
    try:
        property_id = _parse_id(_field(root, "PropertyId"), "PROPERTY_ID")
        price = _parse_price(_field(root, "Price"))
        user = _field(root, "User")
        if not isinstance(user, dict):
            raise _Invalid("MISSING_USER")
        user_id = _parse_id(_field(user, "Id"), "USER_ID")
        user_name = _parse_name(_field(user, "Name"))
        page = _parse_page(_field(root, "Page"))
        ms = _parse_time(_field(root, "UTCTime"))
        if ms is None:
            ms, source = kafka_timestamp_ms, "KAFKA"
        else:
            if ms > kafka_timestamp_ms + MAX_FUTURE_SKEW_MS:
                raise _Invalid("FUTURE_UTC_TIME")
            source = "PAYLOAD"
    except _Invalid as e:
        return Result(reason=e.reason)

    return Result(event={
        "eventId": event_id,
        "propertyId": property_id,
        "price": price,
        "userId": user_id,
        "userName": user_name,
        "page": page,
        "eventTime": format_time(ms),
        "eventTimeMs": ms,
        "timeSource": source,
        "kafkaTimestampMs": kafka_timestamp_ms,
    })


def minute_of(ms: int) -> int:
    return ms - (ms % 60_000)
