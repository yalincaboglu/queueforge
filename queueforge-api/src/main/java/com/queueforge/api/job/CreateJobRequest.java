package com.queueforge.api.job;

import java.nio.charset.StandardCharsets;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import tools.jackson.databind.JsonNode;

public record CreateJobRequest(@NotNull JobType type, @NotNull JsonNode payload,
                               @Min(1) @Max(10) Integer maxAttempts) {
    public CreateJobRequest {
        if (maxAttempts == null) {
            maxAttempts = 3;
        }
    }

    @AssertTrue(message = "Invalid payload for this job type")
    public boolean isPayloadValid() {
        if (type == null || payload == null || !payload.isObject() || payload.size() != 1) {
            return false;
        }
        return (type == JobType.TEXT_STATS && validText(payload.path("text")))
                || (type == JobType.DEMO_FAIL && validFailure(payload))
                || (type == JobType.DEMO_DELAY && validDelay(payload.path("seconds")));
    }

    private static boolean validFailure(JsonNode payload) {
        var count = payload.path("failures");
        var permanent = payload.path("permanent");
        return (permanent.isBoolean() && permanent.asBoolean())
                || (count.isIntegralNumber() && count.canConvertToInt()
                    && count.intValue() >= 1 && count.intValue() <= 10);
    }

    private static boolean validText(JsonNode value) {
        if (!value.isString()) {
            return false;
        }
        String text = value.stringValue();
        return !text.isBlank() && text.indexOf(0) < 0 && StandardCharsets.UTF_8.newEncoder().canEncode(text)
                && text.getBytes(StandardCharsets.UTF_8).length <= 64 * 1024;
    }

    private static boolean validDelay(JsonNode value) {
        return value.isIntegralNumber() && value.canConvertToInt() && value.intValue() >= 0 && value.intValue() <= 10;
    }
}
