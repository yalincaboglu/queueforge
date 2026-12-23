package com.queueforge.api.job;

import java.net.URI;
import java.util.List;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/jobs")
public class JobController {
    private final JobService jobs;

    public JobController(JobService jobs) {
        this.jobs = jobs;
    }

    @PostMapping(consumes = "application/json")
    public ResponseEntity<JobSummary> submit(
            @Valid @RequestBody CreateJobRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String key) {
        return accepted(jobs.submit(request, key));
    }

    @PostMapping("/{id}/retry")
    public ResponseEntity<JobSummary> retry(@PathVariable UUID id) {
        return accepted(jobs.retry(id));
    }

    private ResponseEntity<JobSummary> accepted(JobSummary job) {
        return ResponseEntity.accepted().location(URI.create("/api/v1/jobs/" + job.id())).body(job);
    }

    @GetMapping("/{id}")
    public JobDetails get(@PathVariable UUID id) {
        return jobs.get(id);
    }

    @GetMapping
    public JobPage list(@RequestParam(required = false) JobStatus status,
                        @RequestParam(required = false) JobType type,
                        @RequestParam(defaultValue = "0") @Min(0) int page,
                        @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size,
                        @RequestParam(defaultValue = "createdAt,desc")
                        @Pattern(regexp = "createdAt,(asc|desc)") String sort) {
        return jobs.list(status, type, page, size, sort.equals("createdAt,asc"));
    }

    @GetMapping("/{id}/attempts")
    public List<AttemptDetails> attempts(@PathVariable UUID id) {
        return jobs.attempts(id);
    }
}
