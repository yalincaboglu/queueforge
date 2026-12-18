package com.queueforge.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

import com.queueforge.api.outbox.BrokerRoutes;
import com.queueforge.api.outbox.EventPublisher;
import com.queueforge.api.outbox.OutboxStore;
import com.queueforge.api.outbox.OutboxRelay;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

class OutboxRelayTest {
    @Test
    void acceptsDuringBrokerOutageThenPublishesAfterRestart() throws Exception {
        try (var db = new TestDatabase(); var broker = new TestBroker()) {
            UUID job;
            // Use a refused endpoint instead of stopping a shared broker.
            try (var offline = db.startApi(false, "--spring.rabbitmq.host=127.0.0.1",
                    "--spring.rabbitmq.port=1", "--spring.rabbitmq.password=unused")) {
                job = submit(offline);
                offline.getBean(OutboxRelay.class).drain();
                var sql = offline.getBean(JdbcTemplate.class);
                assertEquals(1, sql.queryForObject("""
                        SELECT count(*) FROM outbox_events WHERE job_id = ? AND status = 'PENDING'
                        AND last_error = 'CONNECTION_ERROR' AND publish_attempts = 1
                        """, Integer.class, job));
            }
            try (var online = db.startApi(true, broker.options())) {
                var sql = online.getBean(JdbcTemplate.class);
                var admin = online.getBean(AmqpAdmin.class);
                try {
                    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                    while (System.nanoTime() < deadline && !"PUBLISHED".equals(
                            sql.queryForObject("SELECT status FROM outbox_events", String.class))) {
                        Thread.sleep(100);
                    }
                    assertEquals(1, sql.queryForObject("""
                            SELECT count(*) FROM outbox_events WHERE status = 'PUBLISHED'
                            AND publish_attempts = 2 AND published_at IS NOT NULL AND last_error IS NULL
                            AND claim_token IS NULL AND lease_until IS NULL
                            """, Integer.class));
                    var routes = online.getBean(BrokerRoutes.class);
                    var rabbit = online.getBean(RabbitTemplate.class);
                    var message = rabbit.receive(routes.queue(), 3000);
                    assertNotNull(message);
                    var json = JsonMapper.shared().readTree(message.getBody());
                    assertEquals(3, json.size());
                    assertEquals(job.toString(), json.path("jobId").asString());
                    assertEquals(1, json.path("schemaVersion").asInt());
                    var eventId = sql.queryForObject("SELECT id FROM outbox_events", UUID.class);
                    assertEquals(eventId.toString(), json.path("eventId").asString());
                    assertEquals(eventId.toString(), message.getMessageProperties().getMessageId());
                    assertEquals(MessageDeliveryMode.PERSISTENT,
                            message.getMessageProperties().getReceivedDeliveryMode());
                    assertEquals("QUEUED", sql.queryForObject("SELECT status FROM jobs", String.class));
                    assertNotNull(admin.getQueueProperties(routes.deadQueue()));
                } finally {
                    broker.removeTestTopology(admin);
                }
            }
        }
    }

    @Test
    void mandatoryReturnOverridesPositiveConfirmAndRetriesWhenBindingIsRestored() throws Exception {
        try (var db = new TestDatabase(); var broker = new TestBroker();
             var api = db.startApi(false, broker.options())) {
            var admin = api.getBean(AmqpAdmin.class);
            var routes = api.getBean(BrokerRoutes.class);
            var sql = api.getBean(JdbcTemplate.class);
            var relay = api.getBean(OutboxRelay.class);
            try {
                assertNotNull(admin.getQueueProperties(routes.queue()));
                var binding = new Binding(routes.queue(), Binding.DestinationType.QUEUE,
                        routes.exchange(), routes.routingKey(), null);
                admin.removeBinding(binding);
                submit(api);
                relay.drain();
                assertEquals(1, sql.queryForObject("""
                        SELECT count(*) FROM outbox_events WHERE status = 'PENDING'
                        AND last_error = 'RETURNED' AND published_at IS NULL
                        """, Integer.class));
                admin.declareBinding(binding);
                sql.update("UPDATE outbox_events SET available_at = now()");
                relay.drain();
                relay.drain();
                assertEquals("PUBLISHED", sql.queryForObject("SELECT status FROM outbox_events", String.class));
                var rabbit = api.getBean(RabbitTemplate.class);
                assertNotNull(rabbit.receive(routes.queue(), 3000));
                assertNull(rabbit.receive(routes.queue()));
            } finally {
                broker.removeTestTopology(admin);
            }
        }
    }

    @Test
    void replaysSameEventIdAfterConfirmationWithoutDatabaseUpdate() throws Exception {
        try (var db = new TestDatabase(); var broker = new TestBroker();
             var api = db.startApi(false, broker.options())) {
            var admin = api.getBean(AmqpAdmin.class);
            var routes = api.getBean(BrokerRoutes.class);
            var sql = api.getBean(JdbcTemplate.class);
            var rabbit = api.getBean(RabbitTemplate.class);
            try {
                submit(api);
                var store = api.getBean(OutboxStore.class);
                var claimed = store.claim().orElseThrow();
                var publisher = api.getBean(EventPublisher.class);
                assertEquals(EventPublisher.Outcome.CONFIRMED, publisher.publish(claimed));
                // Simulate a crash between broker acknowledgement and the PUBLISHED update.
                sql.update("UPDATE outbox_events SET lease_until = now() - interval '1 second'");
                api.getBean(OutboxRelay.class).drain();
                assertFalse(store.published(claimed));
                for (int i = 0; i < 2; i++) {
                    var delivery = rabbit.receive(routes.queue(), 3000);
                    assertNotNull(delivery);
                    assertEquals(claimed.id().toString(), delivery.getMessageProperties().getMessageId());
                }
                assertEquals(1, sql.queryForObject("""
                        SELECT count(*) FROM outbox_events WHERE status = 'PUBLISHED' AND publish_attempts = 2
                        """, Integer.class));
            } finally {
                broker.removeTestTopology(admin);
            }
        }
    }

    @Test
    void routesTerminalEventToSeparateDeadQueue() throws Exception {
        try (var db = new TestDatabase(); var broker = new TestBroker();
             var api = db.startApi(false, broker.options())) {
            var admin = api.getBean(AmqpAdmin.class);
            var routes = api.getBean(BrokerRoutes.class);
            try {
                var id = submit(api);
                api.getBean(JdbcTemplate.class).update(
                        "UPDATE outbox_events SET event_type = 'JOB_FAILED' WHERE job_id = ?", id);
                api.getBean(OutboxRelay.class).drain();
                var rabbit = api.getBean(RabbitTemplate.class);
                var message = rabbit.receive(routes.deadQueue(), 3000);
                assertNotNull(message);
                assertEquals(id.toString(), JsonMapper.shared().readTree(message.getBody()).path("jobId").asString());
                assertNull(rabbit.receive(routes.queue()));
            } finally {
                broker.removeTestTopology(admin);
            }
        }
    }

    private UUID submit(ConfigurableApplicationContext api) throws Exception {
        int port = ((WebServerApplicationContext) api).getWebServer().getPort();
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/jobs"))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"type":"TEXT_STATS","payload":{"text":"local test"}}
                        """)).build();
        try (var client = HttpClient.newHttpClient()) {
            var response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(202, response.statusCode());
            return UUID.fromString(JsonMapper.shared().readTree(response.body()).path("id").asString());
        }
    }
}
