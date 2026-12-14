package com.poc.propertystream.sinks;

import com.poc.propertystream.JobConfig;
import com.poc.propertystream.model.PageViewEvent;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import redis.clients.jedis.JedisPooled;

import java.nio.charset.StandardCharsets;

/**
 * Events that arrived after their window was finalized. Flink cannot count them any more;
 * the reconciler will, because it recomputes every minute touched by newly archived raw logs.
 */
public class LateEventSink implements Sink<PageViewEvent> {
    private static final long serialVersionUID = 1L;
    private final JobConfig cfg;

    public LateEventSink(JobConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public SinkWriter<PageViewEvent> createWriter(WriterInitContext context) {
        return new Writer(cfg);
    }

    static final class Writer implements SinkWriter<PageViewEvent> {
        private static final byte[] RECENT = "late:recent".getBytes(StandardCharsets.UTF_8);
        private final JedisPooled redis;

        Writer(JobConfig cfg) {
            this.redis = new JedisPooled(cfg.redisHost, cfg.redisPort);
        }

        @Override
        public void write(PageViewEvent e, Context context) {
            try (var p = redis.pipelined()) {
                p.hincrBy("stats:counters", "late", 1);
                p.lpush(RECENT, Codec.compress(Codec.eventJson(e)));
                p.ltrim(RECENT, 0, 199);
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
