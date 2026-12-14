package com.poc.propertystream.sinks;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.UpdateOptions;
import com.poc.propertystream.JobConfig;
import com.poc.propertystream.model.MinuteBucket;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.exceptions.JedisNoScriptException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

/**
 * Writes each MinuteBucket to Redis (hot, compressed, via the shared Lua script) and to MongoDB
 * property_minute_metrics (persistent). Both writes are absolute (not increments) and skip buckets
 * the reconciler already owns.
 */
public class MetricsSink implements Sink<MinuteBucket> {
    private static final long serialVersionUID = 1L;
    private final JobConfig cfg;

    public MetricsSink(JobConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public SinkWriter<MinuteBucket> createWriter(WriterInitContext context) {
        return new Writer(cfg);
    }

    static final class Writer implements SinkWriter<MinuteBucket> {
        private static final Logger LOG = LoggerFactory.getLogger(MetricsSink.class);
        private final JobConfig cfg;
        private final JedisPooled redis;
        private final MongoClient mongo;
        private final MongoCollection<Document> metrics;
        private final String script;
        private String sha;

        Writer(JobConfig cfg) {
            this.cfg = cfg;
            this.redis = new JedisPooled(cfg.redisHost, cfg.redisPort);
            this.mongo = MongoClients.create(cfg.mongoUri);
            this.metrics = mongo.getDatabase(cfg.mongoDb).getCollection("property_minute_metrics");
            this.script = loadScript();
            this.sha = redis.scriptLoad(script);
        }

        @Override
        public void write(MinuteBucket b, Context context) {
            long now = System.currentTimeMillis();
            writeMongo(b, now);
            writeRedis(b, now);
        }

        private void writeMongo(MinuteBucket b, long now) {
            List<Document> users = new ArrayList<>();
            for (MinuteBucket.UserCount u : b.users) {
                users.add(new Document("id", u.id).append("name", u.name).append("count", u.count)
                        .append("lastSeen", new Date(u.lastSeenMs)));
            }
            Document set = new Document("propertyId", b.propertyId)
                    .append("page", b.page)
                    .append("minute", new Date(b.minuteMs))
                    .append("count", b.count)
                    .append("priceSum", Codec.round2(b.priceSum))
                    .append("priceMin", Codec.round2(b.priceMin))
                    .append("priceMax", Codec.round2(b.priceMax))
                    .append("avgPrice", Codec.round2(b.priceSum / b.count))
                    .append("users", users)
                    .append("source", "flink")
                    .append("reconciled", false)
                    .append("updatedAt", new Date(now));
            try {
                // Filter excludes reconciled docs; if one exists the upsert collides on _id and we skip.
                metrics.updateOne(
                        Filters.and(Filters.eq("_id", b.id()), Filters.ne("reconciled", true)),
                        new Document("$set", set),
                        new UpdateOptions().upsert(true));
            } catch (MongoWriteException e) {
                if (e.getError().getCategory() != ErrorCategory.DUPLICATE_KEY) throw e;
            }
        }

        private void writeRedis(MinuteBucket b, long now) {
            List<byte[]> args = new ArrayList<>();
            args.add(bytes(String.valueOf(b.minuteMs)));
            args.add(bytes(b.field()));
            args.add(Codec.compress(Codec.bucketJson(b, "flink", now)));
            args.add(bytes(String.valueOf(b.count)));
            args.add(bytes("stream"));
            args.add(bytes(String.valueOf(cfg.metricsTtlSec)));
            args.add(bytes(String.valueOf(cfg.userDayTtlSec)));
            args.add(bytes(Instant.ofEpochMilli(b.minuteMs).atZone(ZoneOffset.UTC).toLocalDate().toString()));
            for (MinuteBucket.UserCount u : b.users) {
                args.add(bytes(String.valueOf(u.id)));
                args.add(bytes(u.name));
                args.add(bytes(String.valueOf(u.count)));
            }
            try {
                redis.evalsha(bytes(sha), List.of(), args);
            } catch (JedisNoScriptException e) {   // Redis restarted and lost its script cache
                sha = redis.scriptLoad(script);
                redis.evalsha(bytes(sha), List.of(), args);
            }
        }

        private static byte[] bytes(String s) {
            return s.getBytes(StandardCharsets.UTF_8);
        }

        private static String loadScript() {
            try (InputStream in = MetricsSink.class.getResourceAsStream("/upsert_bucket.lua")) {
                if (in == null) throw new IllegalStateException("upsert_bucket.lua missing from the jar");
                return new String(in.readAllBytes(), StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public void flush(boolean endOfInput) {
            // writes are synchronous
        }

        @Override
        public void close() {
            try {
                redis.close();
            } finally {
                mongo.close();
            }
            LOG.info("MetricsSink closed");
        }
    }
}
