package com.queueforge.api.job;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class JobRepository {
    private static final String COLUMNS = """
            id, type, status, payload, result, attempt_count, max_attempts, next_run_at,
            error_code, error_message, created_at, updated_at, started_at, finished_at, parent_job_id
            """;

    private final JdbcClient jdbc;
    private final JsonMapper json;

    public JobRepository(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public Job insert(JobType type, JsonNode payload, int maxAttempts) {
        return tryInsert(new CreateJobRequest(type, payload, maxAttempts), null, null).orElseThrow();
    }

    Optional<Job> tryInsert(CreateJobRequest request, String key, String hash) {
        return jdbc.sql("""
                INSERT INTO jobs (id, type, payload, max_attempts, idempotency_key, request_hash)
                VALUES (?, ?, CAST(? AS jsonb), ?, ?, ?)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING
                """ + COLUMNS)
                .params(UUID.randomUUID(), request.type().name(), json.writeValueAsString(request.payload()),
                        request.maxAttempts(), key, hash)
                .query(this::mapJob).optional();
    }

    Optional<Job> findMatchingSubmission(String key, String hash) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM jobs WHERE idempotency_key = ? AND request_hash = ?")
                .params(key, hash).query(this::mapJob).optional();
    }

    public Job insertRetry(UUID parentId) {
        return jdbc.sql("""
                INSERT INTO jobs (id, type, payload, max_attempts, parent_job_id)
                SELECT gen_random_uuid(), type, payload, max_attempts, id
                FROM jobs WHERE id = ? AND status = 'FAILED'
                RETURNING
                """ + COLUMNS).param(parentId).query(this::mapJob).single();
    }

    public Optional<Job> findById(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM jobs WHERE id = ?")
                .param(id).query(this::mapJob).optional();
    }

    public boolean exists(UUID id) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM jobs WHERE id = ?)")
                .param(id).query(Boolean.class).single();
    }

    private Job mapJob(ResultSet row, int index) throws SQLException {
        String result = row.getString("result");
        return new Job(row.getObject("id", UUID.class), JobType.valueOf(row.getString("type")),
                JobStatus.valueOf(row.getString("status")), json.readTree(row.getString("payload")),
                result == null ? null : json.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                        .readTree(result), row.getInt("attempt_count"),
                row.getInt("max_attempts"), instant(row, "next_run_at"), row.getString("error_code"),
                row.getString("error_message"), instant(row, "created_at"), instant(row, "updated_at"),
                instant(row, "started_at"), instant(row, "finished_at"), row.getObject("parent_job_id", UUID.class));
    }

    private static Instant instant(ResultSet row, String column) throws SQLException {
        var value = row.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}
