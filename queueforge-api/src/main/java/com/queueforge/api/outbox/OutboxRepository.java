package com.queueforge.api.outbox;

import java.util.UUID;

import com.queueforge.common.JobEvent;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class OutboxRepository {
    private final JdbcClient jdbc;
    private final JsonMapper json;

    public OutboxRepository(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public void enqueueExecution(UUID jobId) {
        JobEvent event = JobEvent.create(jobId);
        jdbc.sql("""
                INSERT INTO outbox_events (id, job_id, event_type, payload)
                VALUES (?, ?, 'JOB_EXECUTE', CAST(? AS jsonb))
                """).params(event.eventId(), jobId, json.writeValueAsString(event)).update();
    }
}
