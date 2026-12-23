package com.queueforge.api.job;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class JobRequestHashTest {
    private final JsonMapper json = JsonMapper.shared();

    @Test
    void normalizesTheDefaultBudgetButPreservesTextAndJobParameters() {
        var text = json.createObjectNode().put("text", "Hello QueueForge");
        String hash = JobRequestHash.compute(new CreateJobRequest(JobType.TEXT_STATS, text, null));
        assertEquals(hash, JobRequestHash.compute(new CreateJobRequest(JobType.TEXT_STATS, text, 3)));
        assertNotEquals(hash, JobRequestHash.compute(new CreateJobRequest(JobType.TEXT_STATS, text, 4)));
        assertNotEquals(hash, JobRequestHash.compute(new CreateJobRequest(JobType.DEMO_DELAY, text, 3)));
        text.put("text", "Hello QueueForge ");
        assertNotEquals(hash, JobRequestHash.compute(new CreateJobRequest(JobType.TEXT_STATS, text, 3)));
    }

    @Test
    void canonicalizesPayloadFieldOrder() {
        var first = json.createObjectNode().put("a", 1).put("b", 2);
        var second = json.createObjectNode().put("b", 2).put("a", 1);
        assertEquals(JobRequestHash.compute(new CreateJobRequest(JobType.TEXT_STATS, first, 3)),
                JobRequestHash.compute(new CreateJobRequest(JobType.TEXT_STATS, second, 3)));
    }
}
