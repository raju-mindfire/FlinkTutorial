package com.poc.propertystream.sinks;

import com.poc.propertystream.JobConfig;
import com.poc.propertystream.model.PageViewEvent;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import redis.clients.jedis.JedisPooled;

import java.nio.charset.StandardCharsets;

/**
 * Keeps the latest standardized events per property and per user in Redis (capped lists, compressed),
 * so "show me the JSON" clicks on the dashboard are served from memory.
 */
public class RecentEventSink implements Sink<PageViewEvent> {
    private static final long serialVersionUID = 1L;
    private final JobConfig cfg;

    public RecentEventSink(JobConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public SinkWriter<PageViewEvent> createWriter(WriterInitContext context) {
        return new Writer(cfg);
    }

    static final class Writer implements SinkWriter<PageViewEvent> {
        private static final byte[] STATS = "stats:counters".getBytes(StandardCharsets.UTF_8);
        private static final byte[] VALID = "valid".getBytes(StandardCharsets.UTF_8);
        private final JobConfig cfg;
        private final JedisPooled redis;

        Writer(JobConfig cfg) {
            this.cfg = cfg;
            this.redis = new JedisPooled(cfg.redisHost, cfg.redisPort);
        }

        @Override
        public void write(PageViewEvent e, Context context) {
            byte[] blob = Codec.compress(Codec.eventJson(e));
            byte[] pKey = ("ev:p:" + e.propertyId).getBytes(StandardCharsets.UTF_8);
            byte[] uKey = ("ev:u:" + e.userId).getBytes(StandardCharsets.UTF_8);
            try (var p = redis.pipelined()) {
                for (byte[] key : new byte[][]{pKey, uKey}) {
                    p.lpush(key, blob);
                    p.ltrim(key, 0, cfg.eventListMax - 1);
                    p.expire(key, cfg.eventListTtlSec);
                }
                p.hincrBy(STATS, VALID, 1);
                p.sync();
            }
        }

        @Override
        public void flush(boolean endOfInput) {}

        @Override
        public void close() {
            redis.close();
        }
    }
}
