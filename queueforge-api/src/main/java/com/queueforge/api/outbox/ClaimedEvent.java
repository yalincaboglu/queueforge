package com.queueforge.api.outbox;

import java.util.UUID;

public record ClaimedEvent(UUID id, UUID jobId, String eventType, String payload,
                           UUID claimToken, int publishAttempts) {
}
