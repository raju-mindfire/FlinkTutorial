package com.poc.propertystream.functions;

import com.poc.propertystream.model.MinuteBucket;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.Comparator;

/**
 * Turns the window accumulator into a MinuteBucket stamped with the window start.
 * Fires once when the watermark passes the window end, and again for each late event within the
 * allowed lateness. Every firing carries the full absolute total, so writes are idempotent.
 */
public class BucketWindowFunction
        extends ProcessWindowFunction<BucketAggregator.Acc, MinuteBucket, String, TimeWindow> {
    private static final long serialVersionUID = 1L;

    @Override
    public void process(String key, Context ctx, Iterable<BucketAggregator.Acc> elements, Collector<MinuteBucket> out) {
        BucketAggregator.Acc a = elements.iterator().next();
        MinuteBucket b = new MinuteBucket();
        b.propertyId = a.propertyId;
        b.page = a.page;
        b.minuteMs = ctx.window().getStart();
        b.count = a.count;
        b.priceSum = a.priceSum;
        b.priceMin = a.priceMin;
        b.priceMax = a.priceMax;
        a.users.forEach((id, u) -> b.users.add(new MinuteBucket.UserCount(id, u.name, u.count, u.lastSeenMs)));
        b.users.sort(Comparator.comparingLong((MinuteBucket.UserCount u) -> -u.count).thenComparingLong(u -> u.id));
        out.collect(b);
    }
}
