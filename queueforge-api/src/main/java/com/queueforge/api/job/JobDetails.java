package com.queueforge.api.job;

import java.time.Instant;
import java.util.UUID;

import tools.jackson.databind.JsonNode;

public record JobDetails(UUID id, JobType type, JobStatus status, int attemptCount, int maxAttempts,
                         JsonNode result, String errorCode, String errorMessage, Instant nextRunAt,
                         Instant createdAt, Instant updatedAt, Instant startedAt, Instant finishedAt, UUID parentJobId) {
    static JobDetails from(Job job) {
        return new JobDetails(job.id(), job.type(), job.status(), job.attemptCount(), job.maxAttempts(),
                job.result(), job.errorCode(), job.errorMessage(), job.nextRunAt(), job.createdAt(),
                job.updatedAt(), job.startedAt(), job.finishedAt(), job.parentJobId());
    }
}
