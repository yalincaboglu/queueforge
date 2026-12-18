package com.queueforge.api.outbox;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxRepository {
    private final JdbcClient jdbc;

    public OutboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void enqueueExecution(UUID jobId) {
        jdbc.sql("""
                INSERT INTO outbox_events (id, job_id, event_type, payload)
                VALUES (:eventId, :jobId, 'JOB_EXECUTE',
                        jsonb_build_object('eventId', :eventId, 'jobId', :jobId, 'schemaVersion', 1))
                """).param("eventId", UUID.randomUUID()).param("jobId", jobId).update();
    }
}
