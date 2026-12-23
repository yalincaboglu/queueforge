package com.queueforge.worker;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;

import com.queueforge.worker.config.WorkerLimits;
import com.queueforge.worker.execution.ClaimedJob;
import com.queueforge.worker.execution.JobExecutor;
import com.queueforge.worker.execution.JobOutcome;
import com.queueforge.worker.execution.RetryPolicy;
import com.queueforge.worker.handler.DemoFailHandler;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RetryPolicyTest {
    @Test
    void multipliesAndCapsBackoff() {
        var policy = new RetryPolicy(5, 60);
        assertEquals(5, policy.delaySeconds(1));
        assertEquals(15, policy.delaySeconds(2));
        assertEquals(45, policy.delaySeconds(3));
        assertEquals(60, policy.delaySeconds(9));
        assertEquals(4, new RetryPolicy(2, 4).delaySeconds(2));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(5, 4));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(1, 3601));
    }

    @Test
    void retriesOnlyKnownTransientFailuresWithinBudget() throws Exception {
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var executor = new JobExecutor(List.of(new DemoFailHandler()), threads, JsonMapper.shared(),
                    new WorkerLimits(15, 30, 2, 2, 1));
            var first = new ClaimedJob(UUID.randomUUID(), "DEMO_FAIL", """
                    {"failures":1}
                    """, UUID.randomUUID(), 1, 2);
            var last = new ClaimedJob(first.id(), first.type(), first.payload(), UUID.randomUUID(), 2, 2);
            var failure = executor.execute(first);
            assertEquals("TRANSIENT_FAILURE", failure.errorCode());
            assertEquals("RETRY_SCHEDULED", failure.jobStatus(first));
            assertEquals("FAILED", failure.jobStatus(last));
            assertEquals("SUCCEEDED", executor.execute(last).jobStatus(last));
            assertEquals("RETRY_SCHEDULED", JobOutcome.failure("HANDLER_TIMEOUT").jobStatus(first));
            assertEquals("FAILED", JobOutcome.failure("UNSUPPORTED_TYPE").jobStatus(first));
            assertEquals("FAILED", JobOutcome.failure("INVALID_PAYLOAD").jobStatus(first));
        }
    }
}
