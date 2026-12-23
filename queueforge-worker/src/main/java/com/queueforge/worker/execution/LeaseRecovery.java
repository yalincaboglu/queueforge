package com.queueforge.worker.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class LeaseRecovery {
    private static final Logger log = LoggerFactory.getLogger(LeaseRecovery.class);
    private final JobStore store;

    LeaseRecovery(JobStore store) {
        this.store = store;
    }

    @Scheduled(fixedDelayString = "${queueforge.worker.recovery-delay:1s}",
            initialDelayString = "${queueforge.worker.recovery-delay:1s}")
    void poll() {
        int recovered = 0;
        try {
            while (recovered < 25 && store.recoverNext()) {
                recovered++;
            }
        } catch (RuntimeException failure) {
            log.warn("Lease recovery deferred due to {}", failure.getClass().getSimpleName());
        }
        if (recovered > 0) {
            log.info("Recovered {} expired job leases", recovered);
        }
    }
}
