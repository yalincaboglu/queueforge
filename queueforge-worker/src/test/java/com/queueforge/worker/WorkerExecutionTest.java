package com.queueforge.worker;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.queueforge.common.JobEvent;
import com.queueforge.worker.consumer.JobConsumer;
import com.queueforge.worker.execution.JobExecutor;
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
    void redeliveryAfterCommitBeforeAckPreservesTheCompletedAttempt() throws Exception {
        var event = insert("TEXT_STATS", """
                {"text":"one two"}
                """);
        var store = context.getBean(JobStore.class);
        var executor = context.getBean(JobExecutor.class);
        var consumer = context.getBean(JobConsumer.class);
        // Use an exclusive queue and real channels so the normal listeners cannot race this test.
        try (var connection = rabbit.getConnectionFactory().createConnection();
             var control = connection.getDelegate().createChannel()) {
            String isolated = control.queueDeclare().getQueue();
            try {
                try (var original = connection.getDelegate().createChannel()) {
                    original.basicPublish("", isolated, null, json.writeValueAsBytes(event));
                    var delivery = original.basicGet(isolated, false);
                    assertNotNull(delivery);
                    var claim = store.claim(json.readValue(delivery.getBody(), JobEvent.class)).orElseThrow();
                    assertTrue(store.finish(claim, executor.execute(claim)));
                    // Simulate losing the channel after the durable commit and before basicAck.
                }
                try (var replacement = connection.getDelegate().createChannel()) {
                    var replay = replacement.basicGet(isolated, false);
                    assertNotNull(replay);
                    assertTrue(replay.getEnvelope().isRedeliver());
                    var message = new Message(replay.getBody());
                    message.getMessageProperties().setDeliveryTag(replay.getEnvelope().getDeliveryTag());
                    consumer.receive(message, replacement);
                }
                assertNull(control.basicGet(isolated, true));
                assertEquals("SUCCEEDED", status(event));
                assertEquals("SUCCEEDED", attemptStatus(event));
                assertEquals("2", result(event, "words"));
                assertEquals(1, sql.queryForObject("SELECT attempt_count FROM jobs WHERE id = ?",
                        Integer.class, event.jobId()));
            } finally {
                control.queueDelete(isolated);
            }
        }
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

    @Test
    void transientFailureWaitsWithoutEmittingTerminalEvent() throws Exception {
        var event = insert("DEMO_FAIL", """
                {"failures":1}
                """);
        send(event);
        awaitStatus(event, "RETRY_SCHEDULED");
        assertEquals("FAILED", attemptStatus(event));
        assertTrue(sql.queryForObject("""
                SELECT next_run_at = updated_at + interval '5 seconds' AND finished_at IS NULL
                    AND execution_token IS NULL AND lease_until IS NULL AND attempt_count = 1
                FROM jobs WHERE id = ?
                """, Boolean.class, event.jobId()));
        assertTrue(context.getBean(JobStore.class).claim(event).isEmpty());
        assertEquals(0, terminalEvents(event));
    }

    @Test
    void exhaustedTransientAndPermanentFailuresAreTerminal() throws Exception {
        var exhausted = insert("DEMO_FAIL", """
                {"failures":2}
                """);
        sql.update("UPDATE jobs SET max_attempts = 1 WHERE id = ?", exhausted.jobId());
        var permanent = insert("DEMO_FAIL", """
                {"permanent":true}
                """);
        for (var event : java.util.List.of(exhausted, permanent)) {
            send(event);
            awaitStatus(event, "FAILED");
            assertEquals(1, terminalEvents(event));
            assertTrue(sql.queryForObject("""
                    SELECT attempt_count = 1 AND next_run_at IS NULL AND finished_at IS NOT NULL
                    FROM jobs WHERE id = ?
                    """, Boolean.class, event.jobId()));
        }
    }

    @Test
    void terminalEventFailureRollsBackBothJobAndAttempt() {
        var event = insert("DEMO_FAIL", """
                {"permanent":true}
                """);
        var store = context.getBean(JobStore.class);
        var claim = store.claim(event).orElseThrow();
        sql.execute("""
                ALTER TABLE outbox_events ADD CONSTRAINT reject_terminal
                CHECK (job_id <> '%s'::uuid OR event_type <> 'JOB_FAILED')
                """.formatted(event.jobId()));
        try {
            assertThrows(org.springframework.dao.DataAccessException.class,
                    () -> store.finish(claim, JobOutcome.failure("HANDLER_FAILED")));
            assertEquals("RUNNING", status(event));
            assertEquals("RUNNING", attemptStatus(event));
            assertEquals(0, terminalEvents(event));
        } finally {
            sql.execute("ALTER TABLE outbox_events DROP CONSTRAINT reject_terminal");
        }
        assertTrue(store.finish(claim, JobOutcome.failure("HANDLER_FAILED")));
        assertEquals(1, terminalEvents(event));
    }

    private int terminalEvents(JobEvent event) {
        return sql.queryForObject("SELECT count(*) FROM outbox_events WHERE job_id = ? AND event_type = 'JOB_FAILED'",
                Integer.class, event.jobId());
    }

    @Test
    void processesCsvAndRejectsBadStoredDataWithoutRetry() throws Exception {
        var payload = json.createObjectNode().put("csv", "item,cost\n\"A,B\",0.1\nC,0.2").put("column", "cost");
        var event = insert("CSV_SUMMARY", json.writeValueAsString(payload));
        send(event);
        awaitStatus(event, "SUCCEEDED");
        assertEquals("2", result(event, "rowCount"));
        assertEquals("0.3", result(event, "sum"));
        assertEquals(0, new java.math.BigDecimal("0.15").compareTo(new java.math.BigDecimal(result(event, "average"))));

        payload.put("csv", "cost\nbroken");
        var invalid = insert("CSV_SUMMARY", json.writeValueAsString(payload));
        send(invalid);
        awaitStatus(invalid, "FAILED");
        assertEquals("INVALID_PAYLOAD", sql.queryForObject("SELECT error_code FROM jobs WHERE id = ?",
                String.class, invalid.jobId()));
        assertEquals("FAILED", attemptStatus(invalid));
        assertEquals(1, terminalEvents(invalid));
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
