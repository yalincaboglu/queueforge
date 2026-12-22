package com.queueforge.worker.handler;

import java.util.Map;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

@Component
@Profile({"dev", "test"})
public class DemoFailHandler implements JobHandler {
    @Override
    public String type() {
        return "DEMO_FAIL";
    }

    @Override
    public Map<String, Integer> handle(JsonNode payload, int attempt) {
        var permanent = payload.path("permanent");
        if (payload.size() == 1 && permanent.isBoolean() && permanent.asBoolean()) {
            throw new IllegalStateException("Simulated permanent failure");
        }
        var failures = payload.path("failures");
        if (payload.size() != 1 || !failures.isIntegralNumber() || !failures.canConvertToInt()
                || failures.intValue() < 1 || failures.intValue() > 10) {
            throw new IllegalArgumentException("Invalid demo payload");
        }
        if (attempt <= failures.intValue()) {
            throw new TransientJobException();
        }
        return Map.of("attempt", attempt);
    }
}
