package com.queueforge.worker.handler;

import java.util.Map;

import tools.jackson.databind.JsonNode;

public interface JobHandler {
    String type();

    Map<String, ? extends Number> handle(JsonNode payload, int attempt) throws InterruptedException;
}
