package com.queueforge.api.job;

import java.time.Instant;

public record AttemptDetails(int attemptNumber, String status, String workerId, Instant startedAt,
                             Instant finishedAt, String errorCode, String errorMessage) {
}
