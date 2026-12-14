package com.poc.propertystream.model;

import java.util.ArrayList;
import java.util.List;

/** Aggregate of one property + page type for one UTC minute. The unit both Flink and the reconciler write. */
public class MinuteBucket {
    public long propertyId;
    public String page;
    public long minuteMs;
    public long count;
    public double priceSum;
    public double priceMin;
    public double priceMax;
    public List<UserCount> users = new ArrayList<>();

    public MinuteBucket() {}

    public String field() {
        return propertyId + "|" + page;
    }

    public String id() {
        return propertyId + "|" + page + "|" + minuteMs;
    }

    public static class UserCount {
        public long id;
        public String name;
        public long count;
        public long lastSeenMs;

        public UserCount() {}

        public UserCount(long id, String name, long count, long lastSeenMs) {
            this.id = id;
            this.name = name;
            this.count = count;
            this.lastSeenMs = lastSeenMs;
        }
    }
}
