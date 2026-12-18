package com.queueforge.api;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.postgresql.PostgreSQLContainer;

final class TestDatabase implements AutoCloseable {
    private final String schema = "test_" + UUID.randomUUID().toString().replace("-", "");
    private final PostgreSQLContainer container;

    TestDatabase() {
        if (System.getenv("QF_TEST_URL") == null) {
            container = new PostgreSQLContainer("postgres:17.12-alpine");
            container.start();
        } else {
            container = null;
        }
    }

    ConfigurableApplicationContext startApi() {
        return startApi(false, "--spring.rabbitmq.password=unused");
    }

    ConfigurableApplicationContext startApi(boolean scheduled, String... brokerOptions) {
        String url = container == null ? System.getenv("QF_TEST_URL") : container.getJdbcUrl();
        String user = container == null ? System.getenv("QF_TEST_USER") : container.getUsername();
        String password = container == null ? System.getenv("QF_TEST_PASSWORD") : container.getPassword();
        var options = new ArrayList<>(List.of(
                "--server.port=0", "--queueforge.relay.enabled=" + scheduled,
                "--spring.datasource.url=" + url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema,
                "--spring.datasource.username=" + user, "--spring.datasource.password=" + password,
                "--spring.flyway.schemas=" + schema, "--spring.flyway.default-schema=" + schema));
        options.addAll(List.of(brokerOptions));
        return SpringApplication.run(QueueForgeApiApplication.class, options.toArray(String[]::new));
    }

    @Override
    public void close() {
        if (container != null) {
            container.stop();
        }
    }
}
