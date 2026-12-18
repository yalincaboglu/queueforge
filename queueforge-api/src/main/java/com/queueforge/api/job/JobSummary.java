package com.queueforge.api.job;

import java.time.Instant;
import java.util.UUID;

public record JobSummary(UUID id, JobType type, JobStatus status, int attemptCount,
                         int maxAttempts, Instant createdAt) {
    static JobSummary from(Job job) {
        return new JobSummary(job.id(), job.type(), job.status(), job.attemptCount(),
                job.maxAttempts(), job.createdAt());
    }
}
