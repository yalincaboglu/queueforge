package com.queueforge.worker;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.queueforge.common.JobEvent;
import com.queueforge.worker.execution.JobOutcome;
import com.queueforge.worker.execution.JobStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRecoveryTest extends WorkerFixture {
    private JdbcTemplate sql;
    private JobStore store;

    @Override
    String recoveryDelay() {
        return "1h"; // Drive the recovery transactions explicitly in these race tests.
    }

    @BeforeEach
    void services() {
        sql = context.getBean(JdbcTemplate.class);
        store = context.getBean(JobStore.class);
    }

    @Test
    void fencesExpiredOwnerBeforeAndAfterReassignment() {
        var event = create(2);
        var old = store.claim(event).orElseThrow();
        assertFalse(store.recoverNext());
        expire(event);
        var stale = JobOutcome.success(Map.of("seconds", 9));
        assertFalse(store.finish(old, stale));
        assertTrue(store.recoverNext());
        assertFalse(store.recoverNext());
        assertTrue(sql.queryForObject("""
                SELECT status = 'RETRY_SCHEDULED' AND next_run_at = updated_at + interval '5 seconds'
                    AND attempt_count = 1 AND execution_token IS NULL AND lease_until IS NULL
                    AND finished_at IS NULL AND error_code = 'LEASE_EXPIRED'
                FROM jobs WHERE id = ?
                """, Boolean.class, event.jobId()));
        assertTrue(store.claim(event).isEmpty());
        // Emulate the API scheduler making this job due with a fresh event.
        sql.update("UPDATE jobs SET status = 'QUEUED', next_run_at = NULL WHERE id = ?", event.jobId());
        var next = store.claim(enqueue(event.jobId())).orElseThrow();
        assertNotEquals(old.token(), next.token());
        assertFalse(store.finish(old, stale));
        assertTrue(store.finish(next, JobOutcome.success(Map.of("seconds", 0))));
        assertFalse(store.finish(old, stale));
        assertEquals("0", sql.queryForObject("SELECT result ->> 'seconds' FROM jobs WHERE id = ?",
                String.class, event.jobId()));
        assertEquals(List.of("TIMED_OUT", "SUCCEEDED"), sql.queryForList("""
                SELECT status FROM job_attempts WHERE job_id = ? ORDER BY attempt_number
                """, String.class, event.jobId()));
    }

    @Test
    void competingRecoverySkipsLockedJobAndEmitsOneTerminalEvent() {
        var event = create(1);
        store.claim(event).orElseThrow();
        expire(event);
        var tx = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
        try (var other = Executors.newSingleThreadExecutor()) {
            tx.executeWithoutResult(ignored -> {
                assertTrue(store.recoverNext());
                var concurrent = other.submit(store::recoverNext);
                assertFalse(assertDoesNotThrow(() -> concurrent.get(3, TimeUnit.SECONDS)));
            });
        }
        assertFalse(store.recoverNext());
        assertTrue(sql.queryForObject("""
                SELECT j.status = 'FAILED' AND j.finished_at IS NOT NULL AND j.next_run_at IS NULL
                    AND j.execution_token IS NULL AND j.lease_until IS NULL AND a.status = 'TIMED_OUT'
                    AND a.finished_at IS NOT NULL AND a.error_code = 'LEASE_EXPIRED'
                FROM jobs j JOIN job_attempts a ON a.job_id = j.id WHERE j.id = ?
                """, Boolean.class, event.jobId()));
        assertEquals(1, sql.queryForObject("""
                SELECT count(*) FROM outbox_events WHERE job_id = ? AND event_type = 'JOB_FAILED'
                """, Integer.class, event.jobId()));
    }

    @Test
    void rollsBackRecoveryIfFailureNotificationCannotBeStored() {
        var event = create(1);
        store.claim(event).orElseThrow();
        expire(event);
        sql.execute("ALTER TABLE outbox_events ADD CONSTRAINT no_terminal CHECK (event_type <> 'JOB_FAILED') NOT VALID");
        try {
            assertThrows(DataAccessException.class, store::recoverNext);
            assertTrue(sql.queryForObject("""
                    SELECT j.status = 'RUNNING' AND a.status = 'RUNNING' AND j.execution_token = a.execution_token
                    FROM jobs j JOIN job_attempts a ON a.job_id = j.id WHERE j.id = ?
                    """, Boolean.class, event.jobId()));
        } finally {
            sql.execute("ALTER TABLE outbox_events DROP CONSTRAINT no_terminal");
        }
        assertTrue(store.recoverNext());
    }

    private JobEvent create(int maxAttempts) {
        var id = UUID.randomUUID();
        sql.update("""
                INSERT INTO jobs(id, type, payload, max_attempts) VALUES (?, 'DEMO_DELAY', '{"seconds":0}', ?)
                """, id, maxAttempts);
        return enqueue(id);
    }

    private JobEvent enqueue(UUID id) {
        var event = JobEvent.create(id);
        sql.update("""
                INSERT INTO outbox_events(id, job_id, event_type, payload)
                VALUES (?, ?, 'JOB_EXECUTE', CAST(? AS jsonb))
                """, event.eventId(), id, JsonMapper.shared().writeValueAsString(event));
        return event;
    }

    private void expire(JobEvent event) {
        sql.update("UPDATE jobs SET lease_until = now() - interval '1 second' WHERE id = ?", event.jobId());
    }
}
