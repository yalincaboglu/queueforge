package com.queueforge.worker;

import java.util.UUID;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class WorkerFixture {
    final String queue = "qf.test." + UUID.randomUUID();
    final String quarantine = queue + ".quarantine";
    ConfigurableApplicationContext context;
    private PostgreSQLContainer postgres;
    private RabbitMQContainer broker;

    String recoveryDelay() {
        return "1s";
    }

    @BeforeAll
    void startWorker() {
        String url = System.getenv("QF_TEST_URL");
        String user = System.getenv("QF_TEST_USER");
        String password = System.getenv("QF_TEST_PASSWORD");
        if (url == null) {
            postgres = new PostgreSQLContainer("postgres:17.12-alpine");
            postgres.start();
            url = postgres.getJdbcUrl();
            user = postgres.getUsername();
            password = postgres.getPassword();
        }
        String schema = "worker_" + UUID.randomUUID().toString().replace("-", "");
        url += (url.contains("?") ? "&" : "?") + "currentSchema=" + schema;
        Flyway.configure().dataSource(url, user, password).schemas(schema).load().migrate();
        String host = "127.0.0.1";
        int port = 5672;
        String rabbitUser = "queueforge";
        String rabbitPassword = System.getenv("QF_TEST_RABBIT_PASSWORD");
        if (rabbitPassword == null) {
            broker = new RabbitMQContainer("rabbitmq:4.4.2-management-alpine");
            broker.start();
            host = broker.getHost();
            port = broker.getAmqpPort();
            rabbitUser = broker.getAdminUsername();
            rabbitPassword = broker.getAdminPassword();
        }
        context = SpringApplication.run(QueueForgeWorkerApplication.class, "--server.port=0", "--spring.profiles.active=test",
                "--queueforge.worker.recovery-delay=" + recoveryDelay(),
                "--spring.datasource.url=" + url, "--spring.datasource.username=" + user,
                "--spring.datasource.password=" + password, "--spring.rabbitmq.host=" + host,
                "--spring.rabbitmq.port=" + port, "--spring.rabbitmq.username=" + rabbitUser,
                "--spring.rabbitmq.password=" + rabbitPassword, "--queueforge.rabbit.queue=" + queue,
                "--queueforge.rabbit.quarantine=" + quarantine);
    }

    @AfterAll
    void stopWorker() {
        try {
            if (context != null) {
                context.getBean(RabbitListenerEndpointRegistry.class).stop();
                var admin = context.getBean(AmqpAdmin.class);
                admin.deleteQueue(queue);
                admin.deleteQueue(quarantine);
            }
        } finally {
            if (context != null) {
                context.close();
            }
            if (broker != null) {
                broker.stop();
            }
            if (postgres != null) {
                postgres.stop();
            }
        }
    }
}
