package com.queueforge.api.job;

import java.time.Instant;
import java.util.UUID;

import tools.jackson.databind.JsonNode;

public record Job(UUID id, JobType type, JobStatus status, JsonNode payload, JsonNode result,
                  int attemptCount, int maxAttempts, Instant nextRunAt, String errorCode,
                  String errorMessage, Instant createdAt, Instant updatedAt, Instant startedAt,
                  Instant finishedAt, UUID parentJobId) {
}
