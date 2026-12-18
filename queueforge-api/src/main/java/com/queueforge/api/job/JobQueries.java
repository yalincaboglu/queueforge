package com.queueforge.api.job;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class JobQueries {
    private final JdbcClient jdbc;

    public JobQueries(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public JobPage list(JobStatus status, JobType type, int page, int size, boolean ascending) {
        StringBuilder sql = new StringBuilder("""
                SELECT id, type, status, attempt_count, max_attempts, created_at
                FROM jobs WHERE true
                """);
        List<Object> params = new ArrayList<>();
        if (status != null) {
            sql.append(" AND status = ?");
            params.add(status.name());
        }
        if (type != null) {
            sql.append(" AND type = ?");
            params.add(type.name());
        }
        sql.append(ascending ? " ORDER BY created_at, id" : " ORDER BY created_at DESC, id DESC");
        sql.append(" LIMIT ? OFFSET ?");
        params.add(size + 1);
        params.add((long) page * size);
        var rows = jdbc.sql(sql.toString()).params(params).query((row, i) -> new JobSummary(
                row.getObject("id", UUID.class), JobType.valueOf(row.getString("type")),
                JobStatus.valueOf(row.getString("status")), row.getInt("attempt_count"),
                row.getInt("max_attempts"), row.getObject("created_at", OffsetDateTime.class).toInstant())).list();
        return new JobPage(rows.subList(0, Math.min(size, rows.size())), page, size, rows.size() > size);
    }

    public List<AttemptDetails> attempts(UUID jobId) {
        return jdbc.sql("""
                SELECT attempt_number, status, worker_id, started_at, finished_at, error_code, error_message
                FROM job_attempts WHERE job_id = ? ORDER BY attempt_number LIMIT 100
                """).param(jobId).query((row, i) -> {
                    var finished = row.getObject("finished_at", OffsetDateTime.class);
                    return new AttemptDetails(row.getInt("attempt_number"), row.getString("status"),
                            row.getString("worker_id"), row.getObject("started_at", OffsetDateTime.class).toInstant(),
                            finished == null ? null : finished.toInstant(),
                            row.getString("error_code"), row.getString("error_message"));
                }).list();
    }
}
