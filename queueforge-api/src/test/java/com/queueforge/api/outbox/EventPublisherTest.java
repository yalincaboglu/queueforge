package com.queueforge.api.outbox;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.connection.CorrelationData;

import static org.junit.jupiter.api.Assertions.assertEquals;

class EventPublisherTest {
    @Test
    void distinguishesNackTimeoutAndExceptionalCompletion() {
        var nack = new CorrelationData();
        nack.getFuture().complete(new CorrelationData.Confirm(false, "nack"));
        assertEquals(EventPublisher.Outcome.NACK, EventPublisher.awaitConfirm(nack, 10));
        var pending = new CorrelationData();
        assertEquals(EventPublisher.Outcome.TIMEOUT, EventPublisher.awaitConfirm(pending, 1));
        pending.getFuture().completeExceptionally(new IllegalStateException());
        assertEquals(EventPublisher.Outcome.CONNECTION_ERROR, EventPublisher.awaitConfirm(pending, 10));
    }
}
