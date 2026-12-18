package com.queueforge.api;

import java.util.UUID;

import org.springframework.amqp.core.AmqpAdmin;
import org.testcontainers.rabbitmq.RabbitMQContainer;

final class TestBroker implements AutoCloseable {
    private final String prefix = "qf.test." + UUID.randomUUID();
    private final RabbitMQContainer container;

    TestBroker() {
        if (System.getenv("QF_TEST_RABBIT_PASSWORD") == null) {
            container = new RabbitMQContainer("rabbitmq:4.4.2-management-alpine");
            container.start();
        } else {
            container = null;
        }
    }

    String[] options() {
        String host = container == null ? "127.0.0.1" : container.getHost();
        int port = container == null ? 5672 : container.getAmqpPort();
        String user = container == null ? "queueforge" : container.getAdminUsername();
        String password = container == null ? "${QF_TEST_RABBIT_PASSWORD}" : container.getAdminPassword();
        return new String[]{
                "--spring.rabbitmq.host=" + host, "--spring.rabbitmq.port=" + port,
                "--spring.rabbitmq.username=" + user, "--spring.rabbitmq.password=" + password,
                "--queueforge.rabbit.queue=" + prefix + ".execute",
                "--queueforge.rabbit.exchange=" + prefix + ".exchange",
                "--queueforge.rabbit.dead-queue=" + prefix + ".dead",
                "--queueforge.rabbit.dead-exchange=" + prefix + ".dead.exchange",
                "--queueforge.relay.poll-delay=100ms"
        };
    }

    void removeTestTopology(AmqpAdmin admin) {
        admin.deleteQueue(prefix + ".execute");
        admin.deleteQueue(prefix + ".dead");
        admin.deleteExchange(prefix + ".exchange");
        admin.deleteExchange(prefix + ".dead.exchange");
    }

    @Override
    public void close() {
        if (container != null) {
            container.stop();
        }
    }
}
