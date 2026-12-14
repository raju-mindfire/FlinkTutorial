package com.poc.propertystream.model;

/** A validated, standardized page view. */
public class PageViewEvent {
    public String eventId;
    public long propertyId;
    public double price;          // rounded to 2 decimals
    public long userId;
    public String userName;
    public String page;           // "List" | "Room"
    public long eventTimeMs;
    public String eventTime;      // ISO-8601 UTC, millisecond precision
    public String timeSource;     // "PAYLOAD" | "KAFKA" (UTCTime was empty/missing)
    public long kafkaTimestampMs;

    public PageViewEvent() {}
}
