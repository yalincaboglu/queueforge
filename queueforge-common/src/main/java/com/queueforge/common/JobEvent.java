package com.queueforge.common;

import java.util.UUID;

public record JobEvent(UUID eventId, UUID jobId, int schemaVersion) {
    public static final int VERSION = 1;

    public JobEvent {
        if (eventId == null || jobId == null || schemaVersion != VERSION) {
            throw new IllegalArgumentException("Invalid job event");
        }
    }

    public static JobEvent create(UUID jobId) {
        return new JobEvent(UUID.randomUUID(), jobId, VERSION);
    }
}
