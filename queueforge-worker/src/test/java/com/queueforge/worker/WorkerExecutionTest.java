package com.queueforge.worker;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.queueforge.common.JobEvent;
import com.queueforge.worker.execution.JobOutcome;
import com.queueforge.worker.execution.JobStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionTest extends WorkerFixture {
    private final JsonMapper json = JsonMapper.shared();
    private JdbcTemplate sql;
    private RabbitTemplate rabbit;

    @BeforeEach
    void services() {
        sql = context.getBean(JdbcTemplate.class);
        rabbit = context.getBean(RabbitTemplate.class);
    }

    @Test
    void handlesConcurrentAndTerminalDuplicatesOnlyOnce() throws Exception {
        var event = insert("DEMO_DELAY", """
                {"seconds":2}
                """);
        send(event);
        awaitStatus(event, "RUNNING");
        send(event);
        assertEquals("RUNNING", attemptStatus(event));
        awaitStatus(event, "SUCCEEDED");
        assertEquals("SUCCEEDED", attemptStatus(event));
        assertEquals("2", result(event, "seconds"));
        send(event);
        // Send subsequent work through the same bounded consumers.
        var first = insert("TEXT_STATS", """
                {"text":"Hello QueueForge"}
                """);
        var second = insert("TEXT_STATS", """
                {"text":"Hello again"}
                """);
        send(first);
        send(second);
        awaitStatus(first, "SUCCEEDED");
        awaitStatus(second, "SUCCEEDED");
        assertEquals("2", result(first, "words"));
        assertEquals("16", result(first, "length"));
        assertEquals(1, sql.queryForObject("SELECT attempt_count FROM jobs WHERE id = ?", Integer.class, event.jobId()));
        assertEquals(1, sql.queryForObject("SELECT count(*) FROM job_attempts WHERE job_id = ?",
                Integer.class, event.jobId()));
    }

    @Test
    void rejectsStaleTokenWithoutOverwritingJobOrAttempt() {
        var store = context.getBean(JobStore.class);
        var event = insert("DEMO_DELAY", "{\"seconds\":0}");
        var claim = store.claim(event).orElseThrow();
        assertTrue(store.claim(event).isEmpty());
        sql.update("UPDATE jobs SET execution_token = gen_random_uuid() WHERE id = ?", event.jobId());
        assertFalse(store.finish(claim, JobOutcome.failure("STALE")));
        assertEquals("RUNNING", attemptStatus(event));
        assertEquals("RUNNING", status(event));
    }

    @Test
    void quarantinesInvalidAndUnrelatedEnvelopes() {
        rabbit.send("", queue, new Message("not-json".getBytes(StandardCharsets.UTF_8)));
        assertEquals("INVALID_EVENT", notice());
        var event = insert("DEMO_DELAY", "{\"seconds\":0}");
        send(JobEvent.create(event.jobId()));
        assertEquals("UNKNOWN_EVENT", notice());
        assertEquals("QUEUED", status(event));
    }

    @Test
    void invalidPayloadFailsOnceAndCreatesTerminalEvent() throws Exception {
        var event = insert("DEMO_DELAY", "{\"seconds\":11}");
        send(event);
        awaitStatus(event, "FAILED");
        assertEquals("FAILED", attemptStatus(event));
        assertEquals("INVALID_PAYLOAD", sql.queryForObject(
                "SELECT error_code FROM jobs WHERE id = ?", String.class, event.jobId()));
        assertEquals(1, sql.queryForObject("""
                SELECT count(*) FROM outbox_events WHERE job_id = ? AND event_type = 'JOB_FAILED'
                AND status = 'PENDING'
                """, Integer.class, event.jobId()));
    }

    @Test
    void retriesRolledBackCompletionWithoutCreatingAnotherAttempt() throws Exception {
        var event = insert("TEXT_STATS", "{\"text\":\"one two\"}");
        // Sequence increments survive a rollback. Fail the first attempt update after the job update.
        sql.execute("CREATE SEQUENCE completion_writes");
        sql.execute("""
                CREATE FUNCTION reject_first_write() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF nextval('completion_writes') = 1 THEN
                        RAISE EXCEPTION 'simulated conflict' USING ERRCODE = '40001';
                    END IF;
                    RETURN NEW;
                END $$
                """);
        sql.execute("""
                CREATE TRIGGER test_conflict BEFORE UPDATE ON job_attempts
                FOR EACH ROW WHEN (OLD.job_id = '%s'::uuid)
                EXECUTE FUNCTION reject_first_write()
                """.formatted(event.jobId()));
        send(event);
        awaitStatus(event, "SUCCEEDED");
        assertEquals(2, sql.queryForObject("SELECT last_value FROM completion_writes", Integer.class));
        assertEquals("SUCCEEDED", attemptStatus(event));
        assertEquals("2", result(event, "words"));
        assertEquals(1, sql.queryForObject("SELECT attempt_count FROM jobs WHERE id = ?", Integer.class, event.jobId()));
    }

    private JobEvent insert(String type, String payload) {
        var event = JobEvent.create(UUID.randomUUID());
        sql.update("INSERT INTO jobs(id, type, payload) VALUES (?, ?, CAST(? AS jsonb))",
                event.jobId(), type, payload);
        sql.update("""
                INSERT INTO outbox_events(id, job_id, event_type, payload)
                VALUES (?, ?, 'JOB_EXECUTE', CAST(? AS jsonb))
                """, event.eventId(), event.jobId(), json.writeValueAsString(event));
        return event;
    }

    private void send(JobEvent event) {
        rabbit.send("", queue, new Message(json.writeValueAsBytes(event)));
    }

    private String notice() {
        var notice = rabbit.receive(quarantine, 5000);
        assertNotNull(notice);
        return new String(notice.getBody(), StandardCharsets.UTF_8);
    }

    private String result(JobEvent event, String key) {
        return sql.queryForObject("SELECT result ->> ? FROM jobs WHERE id = ?", String.class, key, event.jobId());
    }

    private String attemptStatus(JobEvent event) {
        return sql.queryForObject("SELECT status FROM job_attempts WHERE job_id = ?", String.class, event.jobId());
    }

    private String status(JobEvent event) {
        return sql.queryForObject("SELECT status FROM jobs WHERE id = ?", String.class, event.jobId());
    }

    private void awaitStatus(JobEvent event, String expected) throws InterruptedException {
        long deadline = System.nanoTime() + 8_000_000_000L;
        while (!expected.equals(status(event)) && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertEquals(expected, status(event));
    }
}
