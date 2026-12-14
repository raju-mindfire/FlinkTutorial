package com.poc.propertystream.sinks;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.poc.propertystream.model.MinuteBucket;
import com.poc.propertystream.model.PageViewEvent;
import com.poc.propertystream.validation.Validator;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;

/**
 * JSON shapes stored in Redis, zlib-compressed (Python reads them with zlib.decompress).
 * Keep in sync with services/pipeline/common/codec.py.
 */
public final class Codec {
    static final ObjectMapper MAPPER = new ObjectMapper();

    private Codec() {}

    public static double round2(double v) {
        return BigDecimal.valueOf(v).setScale(2, RoundingMode.HALF_UP).doubleValue();
    }

    public static ObjectNode bucketJson(MinuteBucket b, String source, long updatedAtMs) {
        ObjectNode o = MAPPER.createObjectNode();
        o.put("propertyId", b.propertyId);
        o.put("page", b.page);
        o.put("minuteMs", b.minuteMs);
        o.put("minute", Validator.formatTime(b.minuteMs));
        o.put("count", b.count);
        o.put("priceSum", round2(b.priceSum));
        o.put("priceMin", round2(b.priceMin));
        o.put("priceMax", round2(b.priceMax));
        o.put("avgPrice", b.count == 0 ? 0.0 : round2(b.priceSum / b.count));
        ArrayNode users = o.putArray("users");
        for (MinuteBucket.UserCount u : b.users) {
            ObjectNode un = users.addObject();
            un.put("id", u.id);
            un.put("name", u.name);
            un.put("count", u.count);
            un.put("lastSeenMs", u.lastSeenMs);
        }
        o.put("source", source);
        o.put("updatedAtMs", updatedAtMs);
        return o;
    }

    public static ObjectNode eventJson(PageViewEvent e) {
        ObjectNode o = MAPPER.createObjectNode();
        o.put("eventId", e.eventId);
        o.put("propertyId", e.propertyId);
        o.put("price", e.price);
        o.put("userId", e.userId);
        o.put("userName", e.userName);
        o.put("page", e.page);
        o.put("eventTime", e.eventTime);
        o.put("eventTimeMs", e.eventTimeMs);
        o.put("timeSource", e.timeSource);
        o.put("kafkaTimestampMs", e.kafkaTimestampMs);
        return o;
    }

    public static byte[] compress(ObjectNode node) {
        try {
            byte[] json = MAPPER.writeValueAsBytes(node);
            ByteArrayOutputStream bos = new ByteArrayOutputStream(json.length / 2 + 16);
            try (DeflaterOutputStream dos = new DeflaterOutputStream(bos, new Deflater(Deflater.BEST_SPEED))) {
                dos.write(json);
            }
            return bos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
