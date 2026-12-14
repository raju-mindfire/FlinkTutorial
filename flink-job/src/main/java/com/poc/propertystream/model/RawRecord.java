package com.poc.propertystream.model;

/** A Kafka record exactly as read, plus its coordinates. */
public class RawRecord {
    public String topic;
    public int partition;
    public long offset;
    public long kafkaTimestampMs;
    public String value;

    public RawRecord() {}

    public RawRecord(String topic, int partition, long offset, long kafkaTimestampMs, String value) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.kafkaTimestampMs = kafkaTimestampMs;
        this.value = value;
    }

    /** Same id the archiver uses as the MongoDB raw_logs _id, so the dashboard can link both. */
    public String eventId() {
        return partition + "-" + offset;
    }
}
