package com.queueforge.api.job;

import java.util.UUID;

import com.queueforge.api.outbox.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class RetryScheduler {
    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);
    private final JdbcClient jdbc;
    private final OutboxRepository outbox;
    private final TransactionTemplate transactions;

    public RetryScheduler(JdbcClient jdbc, OutboxRepository outbox, TransactionTemplate transactions) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.transactions = transactions;
    }

    @Scheduled(fixedDelayString = "${queueforge.retry.poll-delay:1s}",
            initialDelayString = "${queueforge.retry.poll-delay:1s}")
    void poll() {
        try {
            enqueueDue();
        } catch (RuntimeException failure) {
            log.warn("Retry batch deferred due to {}", failure.getClass().getSimpleName());
        }
    }

    public void enqueueDue() {
        transactions.executeWithoutResult(tx -> {
            var ids = jdbc.sql("""
                    WITH due AS (
                        SELECT id FROM jobs
                        WHERE status = 'RETRY_SCHEDULED' AND next_run_at <= now()
                          AND attempt_count < max_attempts
                        ORDER BY next_run_at, id LIMIT 50 FOR UPDATE SKIP LOCKED
                    )
                    UPDATE jobs j SET status = 'QUEUED', next_run_at = NULL, updated_at = now(),
                        error_code = NULL, error_message = NULL, worker_id = NULL
                    FROM due WHERE j.id = due.id RETURNING j.id
                    """).query(UUID.class).list();
            ids.forEach(outbox::enqueueExecution);
        });
    }
}
