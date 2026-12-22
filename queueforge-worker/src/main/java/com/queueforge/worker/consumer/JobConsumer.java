package com.queueforge.worker.consumer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import com.queueforge.common.JobEvent;
import com.queueforge.worker.execution.ClaimedJob;
import com.queueforge.worker.execution.JobOutcome;
import com.queueforge.worker.execution.JobExecutor;
import com.queueforge.worker.execution.JobStore;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.json.JsonMapper;

@Component
public class JobConsumer {
    private static final Logger log = LoggerFactory.getLogger(JobConsumer.class);
    private static final JsonMapper EVENTS = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT).build();

    private final JobStore store;
    private final JobExecutor executor;
    private final RabbitTemplate rabbit;
    private final String quarantine;

    public JobConsumer(JobStore store, JobExecutor executor, RabbitTemplate rabbit,
                       @Value("${queueforge.rabbit.quarantine}") String quarantine) {
        this.store = store;
        this.executor = executor;
        this.rabbit = rabbit;
        this.quarantine = quarantine;
    }

    @RabbitListener(queues = "${queueforge.rabbit.queue}", ackMode = "MANUAL")
    public void receive(Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        try {
            process(message.getBody());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            channel.basicNack(tag, false, true);
            return;
        } catch (Exception failure) {
            // Do not log driver exceptions, raw messages or payloads.
            log.warn("Delivery deferred due to {}", failure.getClass().getSimpleName());
            try {
                Thread.sleep(2000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            channel.basicNack(tag, false, true);
            return;
        }
        channel.basicAck(tag, false);
    }

    private void process(byte[] body) throws Exception {
        JobEvent event;
        try {
            if (body.length > 4096) {
                throw new IllegalArgumentException();
            }
            event = EVENTS.readValue(body, JobEvent.class);
            if (event == null) {
                throw new IllegalArgumentException();
            }
        } catch (JacksonException | IllegalArgumentException malformed) {
            quarantine("INVALID_EVENT");
            return;
        }
        var claim = store.claim(event);
        if (claim.isEmpty()) {
            if (!store.knownEvent(event)) {
                quarantine("UNKNOWN_EVENT");
            }
            return;
        }
        var job = claim.get();
        var outcome = executor.execute(job);
        boolean committed = persist(job, outcome);
        log.info("eventId={} jobId={} attempt={} status={}", event.eventId(), job.id(), job.attempt(),
                committed ? outcome.jobStatus(job) : "STALE");
    }

    private boolean persist(ClaimedJob job, JobOutcome outcome) throws InterruptedException {
        // Retry only the fenced completion transaction, never the handler.
        for (int retry = 0; ; retry++) {
            try {
                return store.finish(job, outcome);
            } catch (TransientDataAccessException | DataAccessResourceFailureException
                     | CannotCreateTransactionException failure) {
                if (retry >= 2) {
                    throw failure;
                }
                log.warn("Retrying result write jobId={} attempt={}", job.id(), job.attempt());
                Thread.sleep(500L << retry);
            }
        }
    }

    private void quarantine(String reason) throws Exception {
        // Keep untrusted data out of logs and downstream systems.
        var notice = MessageBuilder.withBody(reason.getBytes(StandardCharsets.UTF_8))
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT).build();
        var confirmation = new CorrelationData();
        rabbit.send("", quarantine, notice, confirmation);
        if (!confirmation.getFuture().get(5, TimeUnit.SECONDS).ack() || confirmation.getReturned() != null) {
            throw new IllegalStateException("Quarantine unavailable");
        }
    }
}
