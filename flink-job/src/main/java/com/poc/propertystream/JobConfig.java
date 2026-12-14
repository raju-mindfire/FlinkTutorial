package com.poc.propertystream;

import java.io.Serializable;

/** Runtime settings, read from environment variables (set in docker-compose.yml). */
public class JobConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    public String kafkaBootstrap;
    public String topic;
    public String groupId;
    public String mongoUri;
    public String mongoDb;
    public String redisHost;
    public int redisPort;

    /** How far out of order events may arrive before the watermark passes them. */
    public long outOfOrdernessSec;
    /** Window state is kept this long after the window closes; later events go to the late side output. */
    public long allowedLatenessSec;

    public long metricsTtlSec;     // pm:/pc:/pmr: minute buckets in Redis
    public long userDayTtlSec;     // ud: user/day activity in Redis
    public long eventListTtlSec;   // ev:p:/ev:u: recent event lists in Redis
    public int eventListMax;

    public static JobConfig fromEnv() {
        JobConfig c = new JobConfig();
        c.kafkaBootstrap = env("KAFKA_BOOTSTRAP", "kafka:9092");
        c.topic = env("KAFKA_TOPIC", "page-views");
        c.groupId = env("FLINK_GROUP_ID", "flink-page-view-analytics");
        c.mongoUri = env("MONGO_URI", "mongodb://mongo:27017");
        c.mongoDb = env("MONGO_DB", "propertystream");
        c.redisHost = env("REDIS_HOST", "redis");
        c.redisPort = Integer.parseInt(env("REDIS_PORT", "6379"));
        c.outOfOrdernessSec = Long.parseLong(env("OUT_OF_ORDERNESS_SEC", "10"));
        c.allowedLatenessSec = Long.parseLong(env("ALLOWED_LATENESS_SEC", "120"));
        c.metricsTtlSec = Long.parseLong(env("METRICS_TTL_SEC", String.valueOf(25 * 3600)));
        c.userDayTtlSec = Long.parseLong(env("USER_DAY_TTL_SEC", String.valueOf(8 * 24 * 3600)));
        c.eventListTtlSec = Long.parseLong(env("EVENT_LIST_TTL_SEC", String.valueOf(6 * 3600)));
        c.eventListMax = Integer.parseInt(env("EVENT_LIST_MAX", "500"));
        return c;
    }

    private static String env(String key, String def) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? def : v;
    }
}
