package com.queueforge.worker.execution;

import java.util.Optional;
import java.util.UUID;

import com.queueforge.common.JobEvent;
import com.queueforge.worker.config.WorkerLimits;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class JobStore {
    private final JdbcClient jdbc;
    private final JsonMapper json;
    private final String workerId;
    private final RetryPolicy retryPolicy;
    private final WorkerLimits limits;

    public JobStore(WorkerLimits limits, RetryPolicy retryPolicy, JdbcClient jdbc, JsonMapper json,
                    @Value("${queueforge.worker.id}") String workerId) {
        if (workerId.isBlank() || workerId.length() > 128) {
            throw new IllegalArgumentException("Worker ID must contain 1 to 128 characters");
        }
        this.limits = limits;
        this.retryPolicy = retryPolicy;
        this.jdbc = jdbc;
        this.json = json;
        this.workerId = workerId;
    }

    @Transactional
    public Optional<ClaimedJob> claim(JobEvent event) {
        var job = jdbc.sql("""
                UPDATE jobs SET status = 'RUNNING', attempt_count = attempt_count + 1,
                    worker_id = ?, execution_token = gen_random_uuid(), lease_until = clock_timestamp() + make_interval(secs => ?),
                    started_at = coalesce(started_at, now()), updated_at = now(), next_run_at = NULL
                WHERE id = ? AND status = 'QUEUED' AND attempt_count < max_attempts
                  AND (next_run_at IS NULL OR next_run_at <= now())
                  AND EXISTS (SELECT 1 FROM outbox_events WHERE id = ? AND job_id = jobs.id
                              AND event_type = 'JOB_EXECUTE')
                RETURNING id, type, payload, execution_token, attempt_count, max_attempts
                """).params(workerId, limits.leaseSeconds(), event.jobId(), event.eventId())
                .query((row, index) -> new ClaimedJob(row.getObject("id", UUID.class), row.getString("type"),
                        row.getString("payload"), row.getObject("execution_token", UUID.class),
                        row.getInt("attempt_count"), row.getInt("max_attempts"))).optional();
        job.ifPresent(value -> jdbc.sql("""
                INSERT INTO job_attempts (id, job_id, attempt_number, execution_token, worker_id, status)
                VALUES (gen_random_uuid(), ?, ?, ?, ?, 'RUNNING')
                """).params(value.id(), value.attempt(), value.token(), workerId).update());
        return job;
    }

    public boolean knownEvent(JobEvent event) {
        return jdbc.sql("""
                SELECT EXISTS (SELECT 1 FROM outbox_events WHERE id = ? AND job_id = ? AND event_type = 'JOB_EXECUTE')
                """).params(event.eventId(), event.jobId()).query(Boolean.class).single();
    }

    @Transactional
    public boolean finish(ClaimedJob job, JobOutcome outcome) {
        return complete(new Attempt(job.id(), job.token(), job.attempt(), job.maxAttempts()), outcome, false);
    }

    @Transactional
    public boolean recoverNext() {
        // Select only ownership metadata. The row lock lasts through the attempt and outbox writes.
        var expired = jdbc.sql("""
                SELECT id, execution_token, attempt_count, max_attempts
                FROM jobs WHERE status = 'RUNNING' AND lease_until <= now()
                ORDER BY lease_until, id LIMIT 1 FOR UPDATE SKIP LOCKED
                """).query((row, index) -> new Attempt(row.getObject("id", UUID.class),
                        row.getObject("execution_token", UUID.class), row.getInt("attempt_count"),
                        row.getInt("max_attempts"))).optional();
        return expired.isPresent() && complete(expired.get(), JobOutcome.failure("LEASE_EXPIRED"), true);
    }

    private record Attempt(UUID id, UUID token, int number, int maxAttempts) {
    }

    private boolean complete(Attempt job, JobOutcome outcome, boolean recovery) {
        String result = outcome.result() == null ? null : json.writeValueAsString(outcome.result());
        String status = outcome.jobStatus(job.number(), job.maxAttempts());
        boolean retry = "RETRY_SCHEDULED".equals(status);
        int changed = jdbc.sql("""
                UPDATE jobs SET status = ?, result = CAST(? AS jsonb), error_code = ?, error_message = NULL,
                    updated_at = now(), finished_at = CASE WHEN ? THEN NULL ELSE now() END,
                    next_run_at = CASE WHEN ? THEN now() + make_interval(secs => ?) END,
                    lease_until = NULL, execution_token = NULL
                WHERE id = ? AND status = 'RUNNING' AND execution_token = ?
                  AND (lease_until <= clock_timestamp()) = ?
                """).params(status, result, outcome.errorCode(), retry, retry, retryPolicy.delaySeconds(job.number()),
                        job.id(), job.token(), recovery).update();
        if (changed == 0) {
            return false;
        }
        int attempts = jdbc.sql("""
                UPDATE job_attempts SET status = ?, finished_at = now(), error_code = ?
                WHERE job_id = ? AND execution_token = ? AND status = 'RUNNING'
                """).params(outcome.attemptStatus(), outcome.errorCode(), job.id(), job.token()).update();
        if (attempts != 1) {
            throw new IllegalStateException("Missing running attempt");
        }
        if ("FAILED".equals(status)) {
            JobEvent event = JobEvent.create(job.id());
            jdbc.sql("""
                    INSERT INTO outbox_events (id, job_id, event_type, payload)
                    VALUES (?, ?, 'JOB_FAILED', CAST(? AS jsonb))
                    """).params(event.eventId(), job.id(), json.writeValueAsString(event)).update();
        }
        return true;
    }
}
