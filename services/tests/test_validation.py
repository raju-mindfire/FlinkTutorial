"""Runs contracts/validation-cases.json (the same cases the Flink job's ValidatorTest runs)."""
import json
import unittest
import zlib
from pathlib import Path

from pipeline.common.validation import validate
from pipeline.metrics import aggregate, bucket_json


def _contracts() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "contracts").exists():
            return parent / "contracts"
    raise FileNotFoundError("contracts/")


class SharedContractCases(unittest.TestCase):
    def test_cases(self):
        doc = json.loads((_contracts() / "validation-cases.json").read_text(encoding="utf-8"))
        ts = doc["kafkaTimestampMs"]
        for case in doc["cases"]:
            with self.subTest(case["name"]):
                res = validate(case["raw"], "0-1", ts)
                exp = case["expect"]
                if not exp["valid"]:
                    self.assertEqual(exp["reason"], res.reason)
                    continue
                self.assertTrue(res.valid, f"expected valid, got {res.reason}")
                e = res.event
                for k in ("propertyId", "userId", "userName", "page", "eventTime", "timeSource"):
                    self.assertEqual(exp[k], e[k], k)
                self.assertAlmostEqual(exp["price"], e["price"], places=9)


class Aggregation(unittest.TestCase):
    def test_bucket(self):
        evs = [validate(json.dumps({"PropertyId": 5, "Price": p, "User": {"Id": u, "Name": n}, "Page": "Room",
                                    "UTCTime": t}), f"0-{i}", 1796896798500).event
               for i, (p, u, n, t) in enumerate([(100, 1, "A", "2026-12-10T09:58:01Z"),
                                                 (200.5, 1, "A2", "2026-12-10T09:58:30Z"),
                                                 (50, 2, "B", "2026-12-10T09:58:59.999Z"),
                                                 (70, 2, "B", "2026-12-10T09:59:00Z")])]
        buckets = aggregate(evs)
        self.assertEqual(2, len(buckets))
        b = buckets[(5, "Room", 1796896680000)]
        self.assertEqual(3, b["count"])
        j = bucket_json(b, "test", 0)
        self.assertEqual(116.83, j["avgPrice"])
        self.assertEqual([1, 2], [u["id"] for u in j["users"]])
        self.assertEqual("A2", j["users"][0]["name"])        # latest spelling wins
        self.assertEqual(j, json.loads(zlib.decompress(zlib.compress(json.dumps(j).encode()))))


if __name__ == "__main__":
    unittest.main()
