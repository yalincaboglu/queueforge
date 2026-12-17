package com.queueforge.api;

import java.util.UUID;

import com.queueforge.api.job.Job;
import com.queueforge.api.job.JobRepository;
import com.queueforge.api.job.JobStatus;
import com.queueforge.api.job.JobType;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

class JobStorageTest {

    @Test
    void migratesEmptySchemaAndPreservesJobAcrossApplicationRestart() {
        try (var db = new TestDatabase()) {
            Job saved;
            try (var api = db.startApi()) {
                var jobs = api.getBean(JobRepository.class);
                var payload = JsonMapper.shared().createObjectNode().put("text", "İstanbul ☕");
                assertTrue(jobs.findById(UUID.randomUUID()).isEmpty());
                saved = jobs.insert(JobType.TEXT_STATS, payload, 3);
                assertEquals(JobStatus.QUEUED, saved.status());
                assertEquals(0, saved.attemptCount());
                assertEquals(payload, saved.payload());
                assertThrows(DataIntegrityViolationException.class,
                        () -> jobs.insert(JobType.TEXT_STATS, payload, 0));
            }
            try (var restarted = db.startApi()) {
                assertEquals(saved, restarted.getBean(JobRepository.class).findById(saved.id()).orElseThrow());
                var sql = restarted.getBean(JdbcTemplate.class);
                assertEquals(1, sql.queryForObject(
                        "SELECT count(*) FROM flyway_schema_history WHERE version = '1' AND success", Integer.class));
                assertEquals("UTC", sql.queryForObject("SHOW TIME ZONE", String.class));
            }
        }
    }

    @Test
    void rejectsDuplicateAttemptsAndOrphanEvents() {
        try (var db = new TestDatabase(); var api = db.startApi()) {
            var sql = api.getBean(JdbcTemplate.class);
            var job = api.getBean(JobRepository.class).insert(JobType.DEMO_DELAY,
                    JsonMapper.shared().createObjectNode().put("seconds", 1), 3);
            String insert = """
                    INSERT INTO job_attempts (id, job_id, attempt_number, execution_token, worker_id, status)
                    VALUES (gen_random_uuid(), ?, 1, gen_random_uuid(), 'worker-1', 'RUNNING')
                    """;
            sql.update(insert, job.id());
            assertThrows(DataIntegrityViolationException.class, () -> sql.update(insert, job.id()));
            assertThrows(DataIntegrityViolationException.class, () -> sql.update("""
                    INSERT INTO outbox_events (id, job_id, event_type, payload)
                    VALUES (gen_random_uuid(), gen_random_uuid(), 'JOB_EXECUTE', '{}')
                    """));
        }
    }
}
