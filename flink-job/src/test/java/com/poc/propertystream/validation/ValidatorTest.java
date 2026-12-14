package com.poc.propertystream.validation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs the shared contract cases (same file the Python reconciler tests use). */
class ValidatorTest {

    @TestFactory
    List<DynamicTest> sharedContractCases() throws Exception {
        JsonNode doc = new ObjectMapper().readTree(new File("../contracts/validation-cases.json"));
        long kafkaTs = doc.get("kafkaTimestampMs").asLong();
        List<DynamicTest> tests = new ArrayList<>();
        for (JsonNode c : doc.get("cases")) {
            tests.add(DynamicTest.dynamicTest(c.get("name").asText(), () -> {
                Validator.Result r = Validator.validate(c.get("raw").asText(), "0-1", kafkaTs);
                JsonNode exp = c.get("expect");
                if (!exp.get("valid").asBoolean()) {
                    assertEquals(exp.get("reason").asText(), r.reason);
                    return;
                }
                assertTrue(r.valid(), "expected valid but got " + r.reason);
                assertEquals(exp.get("propertyId").asLong(), r.event.propertyId);
                assertEquals(exp.get("price").asDouble(), r.event.price, 1e-9);
                assertEquals(exp.get("userId").asLong(), r.event.userId);
                assertEquals(exp.get("userName").asText(), r.event.userName);
                assertEquals(exp.get("page").asText(), r.event.page);
                assertEquals(exp.get("eventTime").asText(), r.event.eventTime);
                assertEquals(exp.get("timeSource").asText(), r.event.timeSource);
            }));
        }
        return tests;
    }
}
