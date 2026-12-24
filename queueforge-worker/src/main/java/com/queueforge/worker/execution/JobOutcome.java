package com.queueforge.worker.execution;

import java.util.Map;

public record JobOutcome(Map<String, ? extends Number> result, String errorCode) {
    public static JobOutcome success(Map<String, ? extends Number> result) {
        return new JobOutcome(result, null);
    }

    public static JobOutcome failure(String code) {
        return new JobOutcome(null, code);
    }

    public String jobStatus(ClaimedJob job) {
        return jobStatus(job.attempt(), job.maxAttempts());
    }

    String jobStatus(int attempt, int maxAttempts) {
        if (attempt < maxAttempts && ("TRANSIENT_FAILURE".equals(errorCode) || timedOut())) {
            return "RETRY_SCHEDULED";
        }
        return errorCode == null ? "SUCCEEDED" : "FAILED";
    }

    private boolean timedOut() {
        return "HANDLER_TIMEOUT".equals(errorCode) || "LEASE_EXPIRED".equals(errorCode);
    }

    public String attemptStatus() {
        if (timedOut()) {
            return "TIMED_OUT";
        }
        return errorCode == null ? "SUCCEEDED" : "FAILED";
    }
}
