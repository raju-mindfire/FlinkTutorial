package com.poc.propertystream;

import com.poc.propertystream.functions.BucketAggregator;
import com.poc.propertystream.functions.BucketWindowFunction;
import com.poc.propertystream.functions.RawRecordDeserializer;
import com.poc.propertystream.functions.ValidateAndStandardize;
import com.poc.propertystream.model.MinuteBucket;
import com.poc.propertystream.model.PageViewEvent;
import com.poc.propertystream.model.RawRecord;
import com.poc.propertystream.sinks.InvalidEventSink;
import com.poc.propertystream.sinks.LateEventSink;
import com.poc.propertystream.sinks.MetricsSink;
import com.poc.propertystream.sinks.RecentEventSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.time.Duration;

/**
 * Kafka "page-views"
 *   -> validate + standardize            (invalid  -> MongoDB invalid_events)
 *   -> recent events per property/user   (Redis capped lists, for the JSON drill-down)
 *   -> event-time 1-minute tumbling windows keyed by property|page
 *        -> MinuteBucket                 (Redis pm:/pc:/ud: + MongoDB property_minute_metrics)
 *        -> too-late events              (counted; the reconciler fixes their buckets)
 */
public class PropertyStreamJob {

    static final OutputTag<PageViewEvent> LATE = new OutputTag<>("late-events") {};

    public static void main(String[] args) throws Exception {
        JobConfig cfg = JobConfig.fromEnv();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<RawRecord> source = KafkaSource.<RawRecord>builder()
                .setBootstrapServers(cfg.kafkaBootstrap)
                .setTopics(cfg.topic)
                .setGroupId(cfg.groupId)
                // resume from offsets committed on the last checkpoint; first start reads the whole 5h topic
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new RawRecordDeserializer())
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setProperty("partition.discovery.interval.ms", "60000")
                .build();

        DataStream<RawRecord> raw = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-page-views")
                .uid("kafka-page-views");

        SingleOutputStreamOperator<PageViewEvent> valid = raw
                .process(new ValidateAndStandardize())
                .name("validate-standardize").uid("validate-standardize");

        valid.getSideOutput(ValidateAndStandardize.INVALID)
                .sinkTo(new InvalidEventSink(cfg)).name("invalid-events-sink").uid("invalid-events-sink");

        valid.sinkTo(new RecentEventSink(cfg)).name("recent-events-sink").uid("recent-events-sink");

        DataStream<PageViewEvent> timed = valid.assignTimestampsAndWatermarks(
                WatermarkStrategy.<PageViewEvent>forBoundedOutOfOrderness(Duration.ofSeconds(cfg.outOfOrdernessSec))
                        .withTimestampAssigner((e, ts) -> e.eventTimeMs)
                        .withIdleness(Duration.ofMinutes(1)))
                .name("event-time-watermarks").uid("event-time-watermarks");

        KeySelector<PageViewEvent, String> byPropertyPage = e -> e.propertyId + "|" + e.page;

        SingleOutputStreamOperator<MinuteBucket> buckets = timed
                .keyBy(byPropertyPage)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .allowedLateness(Duration.ofSeconds(cfg.allowedLatenessSec))
                .sideOutputLateData(LATE)
                .aggregate(new BucketAggregator(), new BucketWindowFunction())
                .name("minute-buckets").uid("minute-buckets");

        buckets.sinkTo(new MetricsSink(cfg)).name("metrics-sink").uid("metrics-sink");
        buckets.getSideOutput(LATE).sinkTo(new LateEventSink(cfg)).name("late-events-sink").uid("late-events-sink");

        env.execute("PropertyStream page-view analytics");
    }
}
