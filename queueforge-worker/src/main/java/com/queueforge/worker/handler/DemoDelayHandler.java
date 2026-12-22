package com.queueforge.worker.handler;

import java.time.Duration;
import java.util.Map;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

@Component
public class DemoDelayHandler implements JobHandler {
    @Override
    public String type() {
        return "DEMO_DELAY";
    }

    @Override
    public Map<String, Integer> handle(JsonNode payload, int attempt) throws InterruptedException {
        var seconds = payload.path("seconds");
        if (payload.size() != 1 || !seconds.isIntegralNumber() || !seconds.canConvertToInt()
                || seconds.intValue() < 0 || seconds.intValue() > 10) {
            throw new IllegalArgumentException("Expected seconds between 0 and 10");
        }
        Thread.sleep(Duration.ofSeconds(seconds.intValue()));
        return Map.of("seconds", seconds.intValue());
    }
}
