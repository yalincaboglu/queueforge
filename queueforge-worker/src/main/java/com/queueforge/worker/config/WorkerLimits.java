package com.queueforge.worker.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public record WorkerLimits(
        @Value("${queueforge.worker.timeout-seconds:15}") int timeoutSeconds,
        @Value("${queueforge.worker.lease-seconds:30}") int leaseSeconds,
        @Value("${spring.rabbitmq.listener.simple.concurrency}") int concurrency,
        @Value("${spring.rabbitmq.listener.simple.max-concurrency:${spring.rabbitmq.listener.simple.concurrency}}")
        int maxConcurrency,
        @Value("${spring.rabbitmq.listener.simple.prefetch}") int prefetch) {

    public WorkerLimits {
        if (timeoutSeconds < 1 || leaseSeconds <= timeoutSeconds || leaseSeconds > 3600) {
            throw new IllegalArgumentException("Expected 1 <= timeoutSeconds < leaseSeconds <= 3600");
        }
        if (concurrency < 1 || concurrency > maxConcurrency || maxConcurrency > 32 || prefetch < 1 || prefetch > 32) {
            throw new IllegalArgumentException("Expected 1 <= concurrency <= maxConcurrency <= 32 and prefetch 1..32");
        }
    }
}
