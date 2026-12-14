package com.poc.propertystream.validation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.poc.propertystream.model.PageViewEvent;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Validation + standardization rules. Mirrored exactly by services/pipeline/common/validation.py;
 * both are tested against contracts/validation-cases.json.
 *
 * Order of checks (first failure wins): JSON -> object -> PropertyId -> Price -> User -> Page -> UTCTime.
 */
public final class Validator {

    public static final long MAX_ID = 9_007_199_254_740_991L;           // JS safe integer
    public static final BigDecimal MAX_PRICE = new BigDecimal("10000000");
    public static final long MAX_FUTURE_SKEW_MS = 5 * 60 * 1000L;         // vs. the Kafka record timestamp

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private static final Pattern DIGITS = Pattern.compile("\\d{1,16}");
    private static final Pattern DECIMAL = Pattern.compile("\\d+(\\.\\d+)?");
    private static final Pattern WS = Pattern.compile("\\s+");
    private static final Pattern TIME = Pattern.compile(
            "(\\d{4})-(\\d{2})-(\\d{2})[T ](\\d{2}):(\\d{2})(?::(\\d{2})(?:\\.(\\d{1,9}))?)?(Z|[+-]\\d{2}:\\d{2})?");
    private static final DateTimeFormatter ISO_MS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private Validator() {}

    public static final class Result {
        public final PageViewEvent event;
        public final String reason;

        private Result(PageViewEvent event, String reason) {
            this.event = event;
            this.reason = reason;
        }

        public boolean valid() {
            return event != null;
        }

        static Result ok(PageViewEvent e) { return new Result(e, null); }
        static Result fail(String reason) { return new Result(null, reason); }
    }

    /** Thrown internally to short-circuit with a reason code. */
    private static final class Invalid extends Exception {
        final String reason;
        Invalid(String reason) {
            super(reason, null, false, false);
            this.reason = reason;
        }
    }

    public static Result validate(String raw, String eventId, long kafkaTimestampMs) {
        JsonNode root;
        try {
            root = MAPPER.readTree(raw == null ? "" : raw);
        } catch (JsonProcessingException e) {
            return Result.fail("INVALID_JSON");
        }
        if (root == null || root.isMissingNode()) {
            return Result.fail("INVALID_JSON");
        }
        if (!root.isObject()) {
            return Result.fail("NOT_AN_OBJECT");
        }
        try {
            PageViewEvent e = new PageViewEvent();
            e.eventId = eventId;
            e.kafkaTimestampMs = kafkaTimestampMs;
            e.propertyId = parseId(field(root, "PropertyId"), "PROPERTY_ID");
            e.price = parsePrice(field(root, "Price"));

            JsonNode user = field(root, "User");
            if (user == null || !user.isObject()) throw new Invalid("MISSING_USER");
            e.userId = parseId(field(user, "Id"), "USER_ID");
            e.userName = parseName(field(user, "Name"));

            e.page = parsePage(field(root, "Page"));

            JsonNode t = field(root, "UTCTime");
            Long ms = parseTime(t);
            if (ms == null) {
                e.eventTimeMs = kafkaTimestampMs;
                e.timeSource = "KAFKA";
            } else {
                if (ms > kafkaTimestampMs + MAX_FUTURE_SKEW_MS) throw new Invalid("FUTURE_UTC_TIME");
                e.eventTimeMs = ms;
                e.timeSource = "PAYLOAD";
            }
            e.eventTime = formatTime(e.eventTimeMs);
            return Result.ok(e);
        } catch (Invalid inv) {
            return Result.fail(inv.reason);
        }
    }

    public static String formatTime(long ms) {
        return ISO_MS.format(Instant.ofEpochMilli(ms));
    }

    /** Exact name first, otherwise the first case-insensitive match. JSON null counts as absent. */
    static JsonNode field(JsonNode obj, String name) {
        JsonNode exact = obj.get(name);
        if (exact != null) return exact.isNull() ? null : exact;
        Iterator<Map.Entry<String, JsonNode>> it = obj.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> f = it.next();
            if (f.getKey().equalsIgnoreCase(name)) {
                return f.getValue().isNull() ? null : f.getValue();
            }
        }
        return null;
    }

    static long parseId(JsonNode n, String what) throws Invalid {
        if (n == null) throw new Invalid("MISSING_" + what);
        BigInteger v;
        if (n.isBoolean()) {
            throw new Invalid("INVALID_" + what);
        } else if (n.isIntegralNumber()) {
            v = n.bigIntegerValue();
        } else if (n.isNumber()) {
            BigDecimal d = n.decimalValue().stripTrailingZeros();
            if (d.scale() > 0) throw new Invalid("INVALID_" + what);
            v = d.toBigInteger();
        } else if (n.isTextual() && DIGITS.matcher(n.asText().strip()).matches()) {
            v = new BigInteger(n.asText().strip());
        } else {
            throw new Invalid("INVALID_" + what);
        }
        if (v.signum() <= 0 || v.compareTo(BigInteger.valueOf(MAX_ID)) > 0) throw new Invalid("INVALID_" + what);
        return v.longValue();
    }

    static double parsePrice(JsonNode n) throws Invalid {
        if (n == null) throw new Invalid("MISSING_PRICE");
        BigDecimal p;
        if (n.isNumber() && !n.isBoolean()) {
            p = n.decimalValue();
        } else if (n.isTextual() && DECIMAL.matcher(n.asText().strip()).matches()) {
            p = new BigDecimal(n.asText().strip());
        } else {
            throw new Invalid("INVALID_PRICE");
        }
        if (p.signum() < 0 || p.compareTo(MAX_PRICE) > 0) throw new Invalid("INVALID_PRICE");
        return p.setScale(2, RoundingMode.HALF_UP).doubleValue();
    }

    static String parseName(JsonNode n) {
        if (n == null || !n.isTextual()) return "Unknown";
        String s = WS.matcher(n.asText().strip()).replaceAll(" ");
        return s.isEmpty() ? "Unknown" : s;
    }

    static String parsePage(JsonNode n) throws Invalid {
        if (n == null) throw new Invalid("MISSING_PAGE");
        if (!n.isTextual()) throw new Invalid("UNKNOWN_PAGE");
        switch (n.asText().strip().toLowerCase()) {
            case "list": return "List";
            case "room": return "Room";
            default: throw new Invalid("UNKNOWN_PAGE");
        }
    }

    /** @return epoch millis, or null when the time is absent/blank (caller falls back to the Kafka timestamp). */
    static Long parseTime(JsonNode n) throws Invalid {
        if (n == null) return null;
        if (n.isTextual() && n.asText().isBlank()) return null;
        if (n.isIntegralNumber()) {
            long v = n.longValue();
            return v >= 100_000_000_000L ? v : v * 1000L;    // ms vs. seconds
        }
        if (!n.isTextual()) throw new Invalid("INVALID_UTC_TIME");

        Matcher m = TIME.matcher(n.asText().strip());
        if (!m.matches()) throw new Invalid("INVALID_UTC_TIME");
        try {
            String frac = m.group(7) == null ? "" : m.group(7);
            int millis = Integer.parseInt((frac + "000").substring(0, 3));
            LocalDateTime ldt = LocalDateTime.of(
                    Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)), Integer.parseInt(m.group(3)),
                    Integer.parseInt(m.group(4)), Integer.parseInt(m.group(5)),
                    m.group(6) == null ? 0 : Integer.parseInt(m.group(6)),
                    millis * 1_000_000);
            String z = m.group(8);
            ZoneOffset off = (z == null || z.equals("Z")) ? ZoneOffset.UTC : ZoneOffset.of(z);
            return ldt.toInstant(off).toEpochMilli();
        } catch (DateTimeException | NumberFormatException e) {
            throw new Invalid("INVALID_UTC_TIME");
        }
    }
}
