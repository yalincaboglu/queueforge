package com.queueforge.api.outbox;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

@Component
public class EventPublisher {
    public enum Outcome { CONFIRMED, RETURNED, NACK, TIMEOUT, CONNECTION_ERROR, INTERRUPTED }

    private final RabbitTemplate rabbit;
    private final BrokerRoutes routes;

    public EventPublisher(RabbitTemplate rabbit, BrokerRoutes routes) {
        this.rabbit = rabbit;
        this.routes = routes;
    }

    public Outcome publish(ClaimedEvent event) {
        boolean failed = "JOB_FAILED".equals(event.eventType());
        var message = MessageBuilder.withBody(event.payload().getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .setMessageId(event.id().toString())
                .build();
        // Correlate by attempt, not event ID: a late confirm can outlive its lease.
        var correlation = new CorrelationData(event.claimToken().toString());
        try {
            rabbit.send(failed ? routes.deadExchange() : routes.exchange(),
                    failed ? routes.deadKey() : routes.routingKey(), message, correlation);
            return awaitConfirm(correlation, 5000);
        } catch (AmqpException ex) {
            return Outcome.CONNECTION_ERROR;
        }
    }

    static Outcome awaitConfirm(CorrelationData correlation, long timeoutMillis) {
        try {
            var confirm = correlation.getFuture().get(timeoutMillis, TimeUnit.MILLISECONDS);
            if (correlation.getReturned() != null) {
                return Outcome.RETURNED;
            }
            return confirm.ack() ? Outcome.CONFIRMED : Outcome.NACK;
        } catch (TimeoutException ex) {
            return Outcome.TIMEOUT;
        } catch (ExecutionException ex) {
            return Outcome.CONNECTION_ERROR;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return Outcome.INTERRUPTED;
        }
    }
}
