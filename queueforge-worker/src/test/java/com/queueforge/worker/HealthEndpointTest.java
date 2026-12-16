package com.queueforge.worker;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;

class HealthEndpointTest {

    @Test
    void exposesOnlySummaryHealthAndHidesEnvironment() throws Exception {
        try (var context = SpringApplication.run(QueueForgeWorkerApplication.class, "--server.port=0");
             var client = HttpClient.newHttpClient()) {
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            URI base = URI.create("http://127.0.0.1:" + port + "/actuator/");

            var health = get(client, base.resolve("health"));
            assertEquals(200, health.statusCode());
            assertEquals(Map.of("status", "UP"), JsonMapper.shared().readValue(health.body(), Map.class));
            assertEquals(404, get(client, base.resolve("env")).statusCode());
            assertEquals(404, get(client, base.resolve("metrics")).statusCode());
        }
    }

    private HttpResponse<String> get(HttpClient client, URI uri) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
