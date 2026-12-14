package com.poc.propertystream.sinks;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.poc.propertystream.JobConfig;
import com.poc.propertystream.model.InvalidRecord;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.bson.Document;
import redis.clients.jedis.JedisPooled;

import java.util.Date;

/** Records rejected events (with the reason) in MongoDB invalid_events and counts them in Redis. */
public class InvalidEventSink implements Sink<InvalidRecord> {
    private static final long serialVersionUID = 1L;
    private final JobConfig cfg;

    public InvalidEventSink(JobConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public SinkWriter<InvalidRecord> createWriter(WriterInitContext context) {
        return new Writer(cfg);
    }

    static final class Writer implements SinkWriter<InvalidRecord> {
        private final JedisPooled redis;
        private final MongoClient mongo;
        private final MongoCollection<Document> invalid;

        Writer(JobConfig cfg) {
            this.redis = new JedisPooled(cfg.redisHost, cfg.redisPort);
            this.mongo = MongoClients.create(cfg.mongoUri);
            this.invalid = mongo.getDatabase(cfg.mongoDb).getCollection("invalid_events");
        }

        @Override
        public void write(InvalidRecord r, Context context) {
            Document d = new Document("_id", r.eventId)
                    .append("reason", r.reason)
                    .append("raw", r.raw)
                    .append("kafka", new Document("topic", r.topic).append("partition", r.partition)
                            .append("offset", r.offset).append("timestamp", new Date(r.kafkaTimestampMs)))
                    .append("detectedAt", new Date(r.detectedAtMs));
            try {
                invalid.insertOne(d);
            } catch (MongoWriteException e) {
                if (e.getError().getCategory() != ErrorCategory.DUPLICATE_KEY) throw e;
                return;   // replay after restart: already recorded, don't count twice
            }
            try (var p = redis.pipelined()) {
                p.hincrBy("stats:counters", "invalid", 1);
                p.hincrBy("stats:invalid_reasons", r.reason, 1);
                p.sync();
            }
        }

        @Override
        public void flush(boolean endOfInput) {}

        @Override
        public void close() {
            try {
                redis.close();
            } finally {
                mongo.close();
            }
        }
    }
}
