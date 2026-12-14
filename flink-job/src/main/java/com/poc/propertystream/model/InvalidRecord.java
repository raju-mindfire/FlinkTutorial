package com.poc.propertystream.model;

/** A record that failed validation; written to MongoDB invalid_events. */
public class InvalidRecord {
    public String eventId;
    public String reason;
    public String raw;
    public String topic;
    public int partition;
    public long offset;
    public long kafkaTimestampMs;
    public long detectedAtMs;

    public InvalidRecord() {}
}
