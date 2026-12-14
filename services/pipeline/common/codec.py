"""Compressed JSON values stored in Redis. Same format the Flink job writes (zlib / java.util.zip.Deflater)."""
import json
import zlib
from decimal import ROUND_HALF_UP, Decimal


def compress(obj) -> bytes:
    return zlib.compress(json.dumps(obj, separators=(",", ":")).encode("utf-8"), 1)


def decompress(blob: bytes):
    return json.loads(zlib.decompress(blob))


def round2(v: float) -> float:
    return float(Decimal(repr(float(v))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
