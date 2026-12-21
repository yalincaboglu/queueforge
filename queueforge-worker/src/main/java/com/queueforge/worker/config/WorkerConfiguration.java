package com.queueforge.worker.config;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Queue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration(proxyBeanMethods = false)
class WorkerConfiguration {
    @Bean
    Declarables workerQueues(JdbcTemplate sql, @Value("${queueforge.rabbit.queue}") String queue,
                             @Value("${queueforge.rabbit.quarantine}") String quarantine) {
        // Listener containers start only after singleton initialization. The API owns migrations.
        Boolean migrated = sql.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM flyway_schema_history WHERE version = '1' AND success)
                    AND to_regclass('jobs') IS NOT NULL AND to_regclass('job_attempts') IS NOT NULL
                    AND to_regclass('outbox_events') IS NOT NULL
                """, Boolean.class);
        if (!Boolean.TRUE.equals(migrated)) {
            throw new IllegalStateException("Start the API to migrate the job schema before starting the worker.");
        }
        if (queue.isBlank() || quarantine.isBlank() || queue.equals(quarantine)) {
            throw new IllegalArgumentException("Execution and quarantine queues must be distinct and nonempty");
        }
        return new Declarables(new Queue(queue, true), new Queue(quarantine, true));
    }

    @Bean(destroyMethod = "shutdownNow")
    ExecutorService handlerExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }
}
