package com.queueforge.api;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.queueforge.api.job.CreateJobRequest;
import com.queueforge.api.job.JobService;
import com.queueforge.api.job.JobType;
import com.queueforge.api.outbox.OutboxStore;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

class OutboxStoreTest {
    @Test
    void skipsLockedRowsAndFencesExpiredClaims() {
        try (var db = new TestDatabase(); var api = db.startApi();
             var other = Executors.newSingleThreadExecutor()) {
            var jobs = api.getBean(JobService.class);
            var store = api.getBean(OutboxStore.class);
            var sql = api.getBean(JdbcTemplate.class);
            var request = new CreateJobRequest(JobType.TEXT_STATS,
                    JsonMapper.shared().createObjectNode().put("text", "test"), 3);
            var first = jobs.submit(request);
            var second = jobs.submit(request);
            var tx = new TransactionTemplate(api.getBean(PlatformTransactionManager.class));
            tx.executeWithoutResult(status -> {
                sql.queryForMap("SELECT id FROM outbox_events WHERE job_id = ? FOR UPDATE", first.id());
                var concurrent = other.submit(store::claim);
                var event = assertDoesNotThrow(() -> concurrent.get(3, TimeUnit.SECONDS)).orElseThrow();
                assertEquals(second.id(), event.jobId());
                assertTrue(store.published(event));
            });

            var old = store.claim().orElseThrow();
            assertTrue(store.claim().isEmpty());
            sql.update("UPDATE outbox_events SET lease_until = now() - interval '1 second' WHERE id = ?", old.id());
            assertFalse(store.published(old));
            var current = store.claim().orElseThrow();
            assertEquals(old.id(), current.id());
            assertNotEquals(old.claimToken(), current.claimToken());
            assertEquals(2, current.publishAttempts());
            assertFalse(store.published(old));
            assertFalse(store.retry(old, "TIMEOUT"));
            assertTrue(store.retry(current, "NACK"));
            assertTrue(store.claim().isEmpty());
            assertEquals(1, sql.queryForObject("""
                    SELECT count(*) FROM outbox_events WHERE status = 'PENDING' AND last_error = 'NACK'
                      AND claim_token IS NULL AND lease_until IS NULL AND available_at > now()
                    """, Integer.class));
        }
    }
}
