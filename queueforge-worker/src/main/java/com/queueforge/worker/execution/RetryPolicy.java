package com.queueforge.worker.execution;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public record RetryPolicy(int initialSeconds, int maxSeconds) {
    public RetryPolicy(@Value("${queueforge.retry.initial-seconds:5}") int initialSeconds,
                       @Value("${queueforge.retry.max-seconds:60}") int maxSeconds) {
        if (initialSeconds < 1 || initialSeconds > maxSeconds || maxSeconds > 3600) {
            throw new IllegalArgumentException("Expected 1 <= initialSeconds <= maxSeconds <= 3600");
        }
        this.initialSeconds = initialSeconds;
        this.maxSeconds = maxSeconds;
    }

    public int delaySeconds(int attempt) {
        int delay = initialSeconds;
        for (int i = 1; i < attempt && delay < maxSeconds; i++) {
            delay = Math.min(maxSeconds, delay * 3);
        }
        return delay;
    }
}
