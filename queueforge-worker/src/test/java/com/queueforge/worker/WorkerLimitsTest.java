package com.queueforge.worker;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;

import com.queueforge.worker.config.WorkerLimits;
import com.queueforge.worker.execution.ClaimedJob;
import com.queueforge.worker.execution.JobExecutor;
import com.queueforge.worker.handler.DemoDelayHandler;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorkerLimitsTest {
    @Test
    void rejectsInvalidBounds() {
        assertThrows(IllegalArgumentException.class, () -> new WorkerLimits(15, 15, 2, 2, 1));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLimits(0, 15, 2, 2, 1));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLimits(5, 15, 0, 2, 1));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLimits(5, 15, 2, 33, 1));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLimits(5, 15, 2, 2, 0));
        assertThrows(IllegalArgumentException.class, () -> new WorkerLimits(5, 15, 2, 2, 33));
    }

    @Test
    void limitsHandlerTimeAndConsumesOneAttempt() throws InterruptedException {
        try (var pool = Executors.newSingleThreadExecutor()) {
            var executor = new JobExecutor(List.of(new DemoDelayHandler()), pool, JsonMapper.shared(),
                    new WorkerLimits(1, 5, 1, 1, 1));
            var job = new ClaimedJob(UUID.randomUUID(), "DEMO_DELAY", """
                    {"seconds":5}
                    """, UUID.randomUUID(), 1, 2);
            var outcome = executor.execute(job);
            assertEquals("HANDLER_TIMEOUT", outcome.errorCode());
            assertEquals("TIMED_OUT", outcome.attemptStatus());
            assertEquals("RETRY_SCHEDULED", outcome.jobStatus(job));
        }
    }
}
