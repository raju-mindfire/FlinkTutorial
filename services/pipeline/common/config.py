import os


def _env(key: str, default: str) -> str:
    v = os.environ.get(key)
    return v if v else default


KAFKA_BOOTSTRAP = _env("KAFKA_BOOTSTRAP", "localhost:19092")
KAFKA_TOPIC = _env("KAFKA_TOPIC", "page-views")
MONGO_URI = _env("MONGO_URI", "mongodb://localhost:27018")
MONGO_DB = _env("MONGO_DB", "propertystream")
REDIS_HOST = _env("REDIS_HOST", "localhost")
REDIS_PORT = int(_env("REDIS_PORT", "6380"))

# Must match the Flink job's JobConfig defaults.
METRICS_TTL_SEC = int(_env("METRICS_TTL_SEC", str(25 * 3600)))
USER_DAY_TTL_SEC = int(_env("USER_DAY_TTL_SEC", str(8 * 24 * 3600)))
