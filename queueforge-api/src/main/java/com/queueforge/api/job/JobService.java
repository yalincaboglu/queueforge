package com.queueforge.api.job;

import java.util.List;
import java.util.UUID;

import com.queueforge.api.outbox.OutboxRepository;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class JobService {
    private final JobRepository jobs;
    private final OutboxRepository outbox;
    private final JobQueries queries;
    private final boolean demoEnabled;

    public JobService(Environment environment, JobRepository jobs, OutboxRepository outbox, JobQueries queries) {
        this.demoEnabled = environment.matchesProfiles("dev", "test");
        this.jobs = jobs;
        this.outbox = outbox;
        this.queries = queries;
    }

    @Transactional
    public JobSummary submit(CreateJobRequest request) {
        checkEnabled(request.type());
        Job job = jobs.insert(request.type(), request.payload(), request.maxAttempts());
        outbox.enqueueExecution(job.id());
        return JobSummary.from(job);
    }

    @Transactional
    public JobSummary retry(UUID id) {
        Job parent = jobs.findById(id).orElseThrow(JobNotFoundException::new);
        if (parent.status() != JobStatus.FAILED) {
            throw new RetryConflictException();
        }
        checkEnabled(parent.type());
        Job child = jobs.insertRetry(id);
        outbox.enqueueExecution(child.id());
        return JobSummary.from(child);
    }

    private void checkEnabled(JobType type) {
        if (type == JobType.DEMO_FAIL && !demoEnabled) {
            throw new DemoDisabledException();
        }
    }

    static class RetryConflictException extends RuntimeException {
    }

    static class DemoDisabledException extends RuntimeException {
    }

    public JobDetails get(UUID id) {
        return JobDetails.from(jobs.findById(id).orElseThrow(JobNotFoundException::new));
    }

    public JobPage list(JobStatus status, JobType type, int page, int size, boolean ascending) {
        return queries.list(status, type, page, size, ascending);
    }

    public List<AttemptDetails> attempts(UUID id) {
        if (!jobs.exists(id)) {
            throw new JobNotFoundException();
        }
        return queries.attempts(id);
    }
}
