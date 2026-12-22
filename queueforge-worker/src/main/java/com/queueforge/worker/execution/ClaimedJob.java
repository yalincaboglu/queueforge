package com.queueforge.worker.execution;

import java.util.UUID;

public record ClaimedJob(UUID id, String type, String payload, UUID token, int attempt, int maxAttempts) {
}
