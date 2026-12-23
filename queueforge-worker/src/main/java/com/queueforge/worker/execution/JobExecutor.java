package com.queueforge.worker.execution;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.queueforge.worker.config.WorkerLimits;
import com.queueforge.worker.handler.JobHandler;
import com.queueforge.worker.handler.TransientJobException;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

@Service
public class JobExecutor {
    private final Map<String, JobHandler> handlers;
    private final ExecutorService executor;
    private final JsonMapper json;
    private final WorkerLimits limits;

    public JobExecutor(List<JobHandler> handlers, ExecutorService executor, JsonMapper json, WorkerLimits limits) {
        this.limits = limits;
        this.handlers = handlers.stream().collect(Collectors.toUnmodifiableMap(JobHandler::type, Function.identity()));
        this.executor = executor;
        this.json = json;
    }

    public JobOutcome execute(ClaimedJob job) throws InterruptedException {
        var handler = handlers.get(job.type());
        if (handler == null) {
            return JobOutcome.failure("UNSUPPORTED_TYPE");
        }
        // Each bounded listener waits for its own task. No JDBC transaction spans handler execution.
        Future<JobOutcome> task;
        try {
            task = executor.submit(() -> JobOutcome.success(handler.handle(json.readTree(job.payload()), job.attempt())));
        } catch (RejectedExecutionException saturated) {
            return JobOutcome.failure("TRANSIENT_FAILURE");
        }
        try {
            return task.get(limits.timeoutSeconds(), TimeUnit.SECONDS);
        } catch (TimeoutException ex) {
            task.cancel(true);
            return JobOutcome.failure("HANDLER_TIMEOUT");
        } catch (InterruptedException ex) {
            task.cancel(true);
            throw ex;
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof TransientJobException) {
                return JobOutcome.failure("TRANSIENT_FAILURE");
            }
            return JobOutcome.failure(ex.getCause() instanceof IllegalArgumentException
                    ? "INVALID_PAYLOAD" : "HANDLER_FAILED");
        }
    }
}
