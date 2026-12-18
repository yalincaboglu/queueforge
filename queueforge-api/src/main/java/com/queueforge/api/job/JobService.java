package com.queueforge.api.job;

import java.util.List;
import java.util.UUID;

import com.queueforge.api.outbox.OutboxRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class JobService {
    private final JobRepository jobs;
    private final OutboxRepository outbox;
    private final JobQueries queries;

    public JobService(JobRepository jobs, OutboxRepository outbox, JobQueries queries) {
        this.jobs = jobs;
        this.outbox = outbox;
        this.queries = queries;
    }

    @Transactional
    public JobSummary submit(CreateJobRequest request) {
        Job job = jobs.insert(request.type(), request.payload(), request.maxAttempts());
        outbox.enqueueExecution(job.id());
        return JobSummary.from(job);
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
