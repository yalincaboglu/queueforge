package com.queueforge.worker.handler;

import java.util.Map;

import tools.jackson.databind.JsonNode;

public interface JobHandler {
    String type();

    Map<String, Integer> handle(JsonNode payload, int attempt) throws InterruptedException;
}
