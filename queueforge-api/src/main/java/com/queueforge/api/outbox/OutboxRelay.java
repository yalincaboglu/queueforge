package com.queueforge.api.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private final OutboxStore store;
    private final EventPublisher publisher;

    public OutboxRelay(OutboxStore store, EventPublisher publisher) {
        this.store = store;
        this.publisher = publisher;
    }

    public void drain() {
        for (int i = 0; i < 10 && !Thread.currentThread().isInterrupted(); i++) {
            var claim = store.claim();
            if (claim.isEmpty()) {
                return;
            }
            var event = claim.get();
            var outcome = publisher.publish(event);
            boolean confirmed = outcome == EventPublisher.Outcome.CONFIRMED;
            boolean updated = confirmed ? store.published(event) : store.retry(event, outcome.name());
            if (!updated) {
                log.warn("Lost outbox lease eventId={} jobId={}", event.id(), event.jobId());
                return;
            }
            if (!confirmed) {
                var level = event.publishAttempts() >= 5 ? log.atError() : log.atWarn();
                level.log("Outbox retry eventId={} jobId={} attempt={} reason={}",
                        event.id(), event.jobId(), event.publishAttempts(), outcome);
                return;
            }
        }
    }
}
