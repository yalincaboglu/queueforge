package com.queueforge.api.outbox;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "queueforge.relay.enabled", matchIfMissing = true)
class RelayScheduler {
    private final OutboxRelay relay;

    RelayScheduler(OutboxRelay relay) {
        this.relay = relay;
    }

    @Scheduled(fixedDelayString = "${queueforge.relay.poll-delay:500ms}")
    void poll() {
        relay.drain();
    }
}
