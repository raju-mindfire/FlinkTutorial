package com.poc.propertystream.functions;

import com.poc.propertystream.model.PageViewEvent;
import org.apache.flink.api.common.functions.AggregateFunction;

import java.util.HashMap;
import java.util.Map;

/** Incrementally aggregates one property/page/minute window: count, price stats and per-user counts. */
public class BucketAggregator implements AggregateFunction<PageViewEvent, BucketAggregator.Acc, BucketAggregator.Acc> {
    private static final long serialVersionUID = 1L;

    public static class Acc {
        public long propertyId;
        public String page;
        public long count;
        public double priceSum;
        public double priceMin = Double.MAX_VALUE;
        public double priceMax = -Double.MAX_VALUE;
        public Map<Long, UserAcc> users = new HashMap<>();

        public Acc() {}
    }

    public static class UserAcc {
        public String name;
        public long count;
        public long lastSeenMs;

        public UserAcc() {}
    }

    @Override
    public Acc createAccumulator() {
        return new Acc();
    }

    @Override
    public Acc add(PageViewEvent e, Acc a) {
        a.propertyId = e.propertyId;
        a.page = e.page;
        a.count++;
        a.priceSum += e.price;
        a.priceMin = Math.min(a.priceMin, e.price);
        a.priceMax = Math.max(a.priceMax, e.price);
        UserAcc u = a.users.computeIfAbsent(e.userId, k -> new UserAcc());
        u.count++;
        if (e.eventTimeMs >= u.lastSeenMs) {      // keep the most recent spelling of the name
            u.lastSeenMs = e.eventTimeMs;
            u.name = e.userName;
        }
        return a;
    }

    @Override
    public Acc getResult(Acc a) {
        return a;
    }

    @Override
    public Acc merge(Acc a, Acc b) {
        a.count += b.count;
        a.priceSum += b.priceSum;
        a.priceMin = Math.min(a.priceMin, b.priceMin);
        a.priceMax = Math.max(a.priceMax, b.priceMax);
        b.users.forEach((id, ub) -> {
            UserAcc ua = a.users.get(id);
            if (ua == null) {
                a.users.put(id, ub);
            } else {
                ua.count += ub.count;
                if (ub.lastSeenMs >= ua.lastSeenMs) {
                    ua.lastSeenMs = ub.lastSeenMs;
                    ua.name = ub.name;
                }
            }
        });
        return a;
    }
}
