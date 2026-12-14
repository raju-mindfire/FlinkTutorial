package com.poc.propertystream.functions;

import com.poc.propertystream.model.InvalidRecord;
import com.poc.propertystream.model.PageViewEvent;
import com.poc.propertystream.model.RawRecord;
import com.poc.propertystream.validation.Validator;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Valid events go to the main output; everything else to the INVALID side output with a reason code. */
public class ValidateAndStandardize extends ProcessFunction<RawRecord, PageViewEvent> {
    private static final long serialVersionUID = 1L;

    public static final OutputTag<InvalidRecord> INVALID = new OutputTag<>("invalid-events") {};

    @Override
    public void processElement(RawRecord in, Context ctx, Collector<PageViewEvent> out) {
        Validator.Result r = Validator.validate(in.value, in.eventId(), in.kafkaTimestampMs);
        if (r.valid()) {
            out.collect(r.event);
            return;
        }
        InvalidRecord bad = new InvalidRecord();
        bad.eventId = in.eventId();
        bad.reason = r.reason;
        bad.raw = in.value;
        bad.topic = in.topic;
        bad.partition = in.partition;
        bad.offset = in.offset;
        bad.kafkaTimestampMs = in.kafkaTimestampMs;
        bad.detectedAtMs = System.currentTimeMillis();
        ctx.output(INVALID, bad);
    }
}
