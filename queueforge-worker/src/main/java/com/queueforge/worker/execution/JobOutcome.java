package com.queueforge.worker.execution;

import java.util.Map;

public record JobOutcome(Map<String, Integer> result, String errorCode) {
    public static JobOutcome success(Map<String, Integer> result) {
        return new JobOutcome(result, null);
    }

    public static JobOutcome failure(String code) {
        return new JobOutcome(null, code);
    }

    public String status() {
        return errorCode == null ? "SUCCEEDED" : "FAILED";
    }
}
