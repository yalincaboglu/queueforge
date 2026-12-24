package com.queueforge.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import com.queueforge.api.job.RetryScheduler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

class JobApiTest {
    private static final String JOBS = "/api/v1/jobs";
    private static final String TEXT = """
            {"type":"TEXT_STATS","payload":{"text":"Hello QueueForge"}}
            """;
    private static final String DELAY = """
            {"type":"DEMO_DELAY","payload":{"seconds":10},"maxAttempts":1}
            """;
    private final TestDatabase database = new TestDatabase();
    private final HttpClient client = HttpClient.newHttpClient();
    private ConfigurableApplicationContext api;
    private JdbcTemplate sql;
    private URI base;

    @BeforeEach
    void start() {
        api = database.startApi(false, "--spring.rabbitmq.password=unused", "--queueforge.retry.poll-delay=1h");
        sql = api.getBean(JdbcTemplate.class);
        int port = ((WebServerApplicationContext) api).getWebServer().getPort();
        base = URI.create("http://127.0.0.1:" + port);
    }

    @AfterEach
    void stop() {
        client.close();
        if (api != null) {
            api.close();
        }
        database.close();
    }

    @Test
    void acceptsJobAndStoresOnlyIdentifiersInPendingEvent() throws Exception {
        var response = post(TEXT);
        var job = body(response, 202);
        String id = job.path("id").asString();
        assertEquals(JOBS + "/" + id, response.headers().firstValue("Location").orElseThrow());
        assertEquals("QUEUED", job.path("status").asString());
        assertEquals(0, job.path("attemptCount").asInt());
        assertEquals(3, job.path("maxAttempts").asInt());
        var details = get(JOBS + "/" + id);
        assertEquals(id, details.path("id").asString());
        assertEquals("TEXT_STATS", details.path("type").asString());
        assertFalse(details.has("payload"));
        assertTrue(get(JOBS + "/" + id + "/attempts").isEmpty());
        assertEquals(1, sql.queryForObject("""
                SELECT count(*) FROM outbox_events
                WHERE job_id = ? AND status = 'PENDING' AND event_type = 'JOB_EXECUTE'
                AND payload = jsonb_build_object('eventId', id, 'jobId', job_id, 'schemaVersion', 1)
                """, Integer.class, UUID.fromString(id)));
    }

    @Test
    void rollsBackJobWhenOutboxInsertFails() throws Exception {
        sql.execute("ALTER TABLE outbox_events ADD CONSTRAINT simulate_failure CHECK (false)");
        var failure = problem(post(TEXT), 500);
        assertFalse(failure.toString().contains("simulate_failure"));
        assertFalse(failure.toString().contains("Hello QueueForge"));
        assertEmptyStorage();
    }

    @Test
    void filtersSortsAndPagesWithoutReturningPayloads() throws Exception {
        String first = body(post(TEXT), 202).path("id").asString();
        var delay = body(post(DELAY), 202);
        assertEquals(1, delay.path("maxAttempts").asInt());
        String last = body(post(TEXT), 202).path("id").asString();
        String query = JOBS + "?status=QUEUED&type=TEXT_STATS&size=1&sort=createdAt,asc";
        var page = get(query);
        assertEquals(first, page.at("/items/0/id").asString());
        assertTrue(page.path("hasNext").asBoolean());
        assertFalse(page.at("/items/0").has("payload"));
        var next = get(query + "&page=1");
        assertEquals(last, next.at("/items/0/id").asString());
        assertFalse(next.path("hasNext").asBoolean());
        assertEquals(last, get(JOBS).at("/items/0/id").asString());
        assertEquals(0, get(JOBS + "?status=FAILED").path("items").size());
    }

    @Test
    void returnsResultAndOrderedAttemptHistoryWithoutExecutionTokens() throws Exception {
        var id = UUID.fromString(body(post(TEXT), 202).path("id").asString());
        sql.update("""
                UPDATE jobs SET status = 'SUCCEEDED', attempt_count = 2,
                  result = '{"words":2}', finished_at = now() WHERE id = ?
                """, id);
        sql.update("""
                INSERT INTO job_attempts (id, job_id, attempt_number, execution_token, worker_id, status)
                VALUES (gen_random_uuid(), ?, 2, gen_random_uuid(), 'w2', 'SUCCEEDED'),
                       (gen_random_uuid(), ?, 1, gen_random_uuid(), 'w1', 'FAILED')
                """, id, id);
        assertEquals(2, get(JOBS + "/" + id).at("/result/words").asInt());
        var attempts = get(JOBS + "/" + id + "/attempts");
        assertEquals(2, attempts.size());
        assertEquals(1, attempts.at("/0/attemptNumber").asInt());
        assertEquals("SUCCEEDED", attempts.at("/1/status").asString());
        assertFalse(attempts.get(0).has("executionToken"));
    }

    @Test
    void rejectsInvalidInputBeforeWriting() throws Exception {
        for (String invalid : new String[]{"{", "{}", TEXT + TEXT, TEXT.replace("TEXT_STATS", "DEMO_FAIL"),
                TEXT.replace("\"TEXT_STATS\"", "0"), TEXT.replace("Hello QueueForge", " "),
                TEXT.replace("Hello QueueForge", "\\u0000"), TEXT.replace("Hello QueueForge", "ş".repeat(32769)),
                DELAY.replace(":10", ":11"), DELAY.replace(":10", ":-1"), DELAY.replace(":10", ":1.5"),
                DELAY.replace(":1}", ":0}"), DELAY.replace(":1}", ":11}"), DELAY.replace(":1}", ":1.5}"),
                DELAY.replace(":1}", ":\"3\"}"), DELAY.replace(":10", ":1,\"seconds\":2"),
                DELAY.replace(":10", ":1,\"other\":2")}) {
            problem(post(invalid), 400);
        }
        problem(post(TEXT.replace("Hello QueueForge", "x".repeat(524288))), 413);
        assertEmptyStorage();
        body(post(TEXT.replace("Hello QueueForge", "ş".repeat(32768))), 202);
        body(post(DELAY.replace(":10", ":0")), 202);
    }

    @Test
    void reportsInvalidParametersAndMissingJobsAsProblems() throws Exception {
        for (String suffix : new String[]{"/invalid", "?page=-1", "?size=101", "?size=0",
                "?status=BAD", "?type=BAD", "?sort=payload,asc"}) {
            problem(send(JOBS + suffix, null), 400);
        }
        String missing = JOBS + "/" + UUID.randomUUID();
        problem(send(missing, null), 404);
        problem(send(missing + "/attempts", null), 404);
    }

    @Test
    void manualRetryKeepsParentAndRejectsInvalidTransitions() throws Exception {
        UUID id = UUID.fromString(body(post(DELAY), 202).path("id").asString());
        String path = JOBS + "/" + id + "/retry";
        problem(send(JOBS + "/" + UUID.randomUUID() + "/retry", ""), 404);
        problem(send(path, ""), 409);
        sql.update("UPDATE jobs SET status = 'FAILED', attempt_count = 1, finished_at = now() WHERE id = ?", id);
        sql.update("""
                INSERT INTO job_attempts(id, job_id, attempt_number, execution_token, worker_id, status)
                VALUES(gen_random_uuid(), ?, 1, gen_random_uuid(), 'w1', 'FAILED')
                """, id);
        var response = send(path, "");
        var child = body(response, 202);
        String location = response.headers().firstValue("Location").orElseThrow();
        assertEquals(JOBS + "/" + child.path("id").asString(), location);
        assertEquals(id.toString(), get(location).path("parentJobId").asString());
        assertEquals("QUEUED", child.path("status").asString());
        assertEquals(0, child.path("attemptCount").asInt());
        assertEquals(1, child.path("maxAttempts").asInt());
        assertEquals("FAILED", get(JOBS + "/" + id).path("status").asString());
        assertEquals(1, get(JOBS + "/" + id + "/attempts").size());
        assertEquals(1, sql.queryForObject("""
                SELECT count(*) FROM jobs c JOIN jobs p ON p.id = c.parent_job_id
                JOIN outbox_events e ON e.job_id = c.id
                WHERE p.id = ? AND p.type = c.type AND c.payload = p.payload AND e.event_type = 'JOB_EXECUTE'
                """, Integer.class, id));
        sql.execute("ALTER TABLE outbox_events ADD CONSTRAINT reject_new CHECK (false) NOT VALID");
        problem(send(path, ""), 500);
        assertEquals(2, sql.queryForObject("SELECT count(*) FROM jobs", Integer.class));
    }

    @Test
    void concurrentSchedulersPublishOnceAndRollBackOnOutboxFailure() throws Exception {
        UUID id = UUID.fromString(body(post(TEXT), 202).path("id").asString());
        sql.update("""
                UPDATE jobs SET status = 'RETRY_SCHEDULED', attempt_count = 1,
                    next_run_at = now() + interval '1 hour' WHERE id = ?
                """, id);
        var scheduler = api.getBean(RetryScheduler.class);
        scheduler.enqueueDue();
        assertEquals("RETRY_SCHEDULED", get(JOBS + "/" + id).path("status").asString());
        sql.update("UPDATE jobs SET next_run_at = now() WHERE id = ?", id);
        sql.execute("ALTER TABLE outbox_events ADD CONSTRAINT reject_new CHECK (false) NOT VALID");
        assertThrows(org.springframework.dao.DataAccessException.class, scheduler::enqueueDue);
        assertEquals("RETRY_SCHEDULED", get(JOBS + "/" + id).path("status").asString());
        sql.execute("ALTER TABLE outbox_events DROP CONSTRAINT reject_new");
        try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(scheduler::enqueueDue);
            var second = pool.submit(scheduler::enqueueDue);
            first.get();
            second.get();
        }
        assertEquals("QUEUED", get(JOBS + "/" + id).path("status").asString());
        assertEquals(2, sql.queryForObject("SELECT count(*) FROM outbox_events WHERE job_id = ?", Integer.class, id));
    }

    @Test
    void demoRequiresExplicitProfileAndBoundedParameters() throws Exception {
        String demo = """
                {"type":"DEMO_FAIL","payload":{"failures":1}}
                """;
        problem(post(demo), 400);
        api.close();
        api = database.startApi(false, "--spring.rabbitmq.password=unused", "--spring.profiles.active=test");
        base = URI.create("http://127.0.0.1:" + ((WebServerApplicationContext) api).getWebServer().getPort());
        problem(post(demo.replace(":1", ":11")), 400);
        problem(post(demo.replace(":1", ":0")), 400);
        body(post(demo), 202);
        body(post(demo.replace("failures", "permanent").replace(":1", ":true")), 202);
    }

    @Test
    void replayAfterRestartReturnsCurrentJobWithoutAnotherEvent() throws Exception {
        var first = send(JOBS, TEXT, "order-42");
        var id = body(first, 202).path("id").asString();
        sql.update("UPDATE jobs SET status = 'SUCCEEDED', attempt_count = 1 WHERE id = ?", UUID.fromString(id));
        api.close();
        api = database.startApi();
        sql = api.getBean(JdbcTemplate.class);
        base = URI.create("http://127.0.0.1:" + ((WebServerApplicationContext) api).getWebServer().getPort());
        var replay = send(JOBS, """
                { "maxAttempts":3, "payload":{"text":"Hello QueueForge"}, "type":"TEXT_STATS" }
                """, "order-42");
        assertEquals(first.headers().firstValue("Location"), replay.headers().firstValue("Location"));
        var summary = body(replay, 202);
        assertEquals(id, summary.path("id").asString());
        assertEquals("SUCCEEDED", summary.path("status").asString());
        assertEquals(1, summary.path("attemptCount").asInt());
        assertFalse(replay.body().contains("order-42"));
        assertFalse(summary.has("requestHash"));
        assertSingleSubmission();
    }

    @Test
    void rejectsDifferentInputsWithoutLeakingTheOriginalRequest() throws Exception {
        body(send(JOBS, TEXT, "private-key"), 202);
        for (String changed : new String[]{TEXT.replace("Hello", "hello"), DELAY,
                """
                {"type":"TEXT_STATS","payload":{"text":"Hello QueueForge"},"maxAttempts":4}
                """}) {
            var error = problem(send(JOBS, changed, "private-key"), 409);
            assertFalse(error.toString().contains("private-key"));
            assertFalse(error.toString().contains("Hello QueueForge"));
        }
        assertSingleSubmission();
    }

    @Test
    void validatesKeysAndKeepsUnkeyedSubmissionsIndependent() throws Exception {
        for (String key : new String[]{"", "two words", "a,b", "a".repeat(129)}) {
            problem(send(JOBS, TEXT, key), 400);
        }
        problem(send(JOBS, TEXT, "one", "two"), 400);
        assertEmptyStorage();
        body(send(JOBS, TEXT, "A".repeat(128)), 202);
        body(send(JOBS, TEXT, "a".repeat(128)), 202);
        body(post(TEXT), 202);
        body(post(TEXT), 202);
        assertEquals(4, sql.queryForObject("SELECT count(*) FROM jobs", Integer.class));
        assertEquals(4, sql.queryForObject("SELECT count(*) FROM outbox_events", Integer.class));
    }

    @Test
    void failedTransactionDoesNotReserveKey() throws Exception {
        sql.execute("ALTER TABLE outbox_events ADD CONSTRAINT reject_new CHECK (false)");
        problem(send(JOBS, TEXT, "retry-me"), 500);
        assertEmptyStorage();
        sql.execute("ALTER TABLE outbox_events DROP CONSTRAINT reject_new");
        body(send(JOBS, DELAY, "retry-me"), 202);
        assertSingleSubmission();
    }

    @Test
    void concurrentIdenticalRequestsShareOneJobAndOneEvent() throws Exception {
        raceSubmissions(false);
    }

    @Test
    void concurrentDifferentRequestsOnlyAcceptTheWinningBody() throws Exception {
        raceSubmissions(true);
    }

    private void raceSubmissions(boolean mixed) throws Exception {
        int clients = 12;
        var barrier = new CyclicBarrier(clients);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = IntStream.range(0, clients).mapToObj(i -> pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                return send(JOBS, mixed && i % 2 == 1 ? DELAY : TEXT, "concurrent");
            })).toList();
            for (var call : calls) {
                call.get(20, TimeUnit.SECONDS);
            }
            assertSingleSubmission();
            String winner = sql.queryForObject("SELECT type FROM jobs", String.class);
            String id = sql.queryForObject("SELECT id::text FROM jobs", String.class);
            for (int i = 0; i < clients; i++) {
                var response = calls.get(i).get();
                String requested = mixed && i % 2 == 1 ? "DEMO_DELAY" : "TEXT_STATS";
                if (requested.equals(winner)) {
                    assertEquals(id, body(response, 202).path("id").asString());
                    assertEquals(JOBS + "/" + id, response.headers().firstValue("Location").orElseThrow());
                } else {
                    problem(response, 409);
                }
            }
        }
    }

    private void assertSingleSubmission() {
        assertEquals(1, sql.queryForObject("SELECT count(*) FROM jobs", Integer.class));
        assertEquals(1, sql.queryForObject("SELECT count(*) FROM outbox_events", Integer.class));
        assertEquals(1, sql.queryForObject("""
                SELECT count(*) FROM jobs j JOIN outbox_events e ON j.id = e.job_id
                WHERE e.event_type = 'JOB_EXECUTE' AND j.request_hash ~ '^[0-9a-f]{64}$'
                """, Integer.class));
    }

    @Test
    void csvLimitCountsDecodedUtf8BytesAndRejectsInvalidJobsBeforeStorage() throws Exception {
        String prefix = "name,value\n";
        String suffix = ",1";
        int remaining = 256 * 1024 - prefix.length() - suffix.length();
        String exact = prefix + "ş".repeat(remaining / 2) + "a".repeat(remaining % 2) + suffix;
        for (String invalid : new String[]{exact + "0", "value\nNaN", "value\n\"unclosed", "value\n",
                "name,value\nx", "value,value\n1,2", "https://example.org/data.csv", "C:/data.csv"}) {
            problem(post(csvRequest(invalid)), 400);
        }
        problem(post(csvRequest("value\n1").replace("\"csv\":", "\"url\":")), 400);
        problem(post(csvRequest("value\n1").replace("\"csv\":", "\"path\":")), 400);
        assertEmptyStorage();
        var accepted = body(post(csvRequest(exact)), 202);
        assertEquals("CSV_SUMMARY", accepted.path("type").asString());
        assertEquals(1, sql.queryForObject("SELECT count(*) FROM outbox_events", Integer.class));
    }

    @Test
    void csvSelectionAffectsIdempotencyAndResultsPreservePrecision() throws Exception {
        String request = csvRequest("value,other\n123456789012345678.12,9");
        var accepted = body(send(JOBS, request, "csv-1"), 202);
        assertEquals(accepted, body(send(JOBS, request, "csv-1"), 202));
        problem(send(JOBS, request.replace("\"value\"", "\"other\""), "csv-1"), 409);
        assertSingleSubmission();
        sql.update("""
                UPDATE jobs SET status = 'SUCCEEDED', result = '{"sum":123456789012345678.12}'
                """);
        var response = send(JOBS + "/" + accepted.path("id").asString(), null);
        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("123456789012345678.12"));
    }

    private String csvRequest(String csv) {
        var json = JsonMapper.shared();
        var request = json.createObjectNode().put("type", "CSV_SUMMARY");
        request.set("payload", json.createObjectNode().put("csv", csv).put("column", "value"));
        return json.writeValueAsString(request);
    }

    private void assertEmptyStorage() {
        assertEquals(0, sql.queryForObject("SELECT count(*) FROM jobs", Integer.class));
        assertEquals(0, sql.queryForObject("SELECT count(*) FROM outbox_events", Integer.class));
    }

    private JsonNode get(String path) throws Exception {
        return body(send(path, null), 200);
    }

    private HttpResponse<String> post(String json) throws Exception {
        return send(JOBS, json);
    }

    private HttpResponse<String> send(String path, String payload, String... keys) throws Exception {
        var request = HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(10));
        for (String key : keys) {
            request.header("Idempotency-Key", key);
        }
        if (payload != null) {
            request.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(payload));
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode problem(HttpResponse<String> response, int expected) {
        var problem = body(response, expected);
        assertEquals(expected, problem.path("status").asInt());
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
        return problem;
    }

    private JsonNode body(HttpResponse<String> response, int expected) {
        assertEquals(expected, response.statusCode(), response::body);
        return JsonMapper.shared().readTree(response.body());
    }
}
