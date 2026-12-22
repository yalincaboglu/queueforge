package com.queueforge.worker.handler;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.regex.Pattern;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

@Component
public class TextStatsHandler implements JobHandler {
    private static final Pattern WORD = Pattern.compile("\\S+", Pattern.UNICODE_CHARACTER_CLASS);

    @Override
    public String type() {
        return "TEXT_STATS";
    }

    @Override
    public Map<String, Integer> handle(JsonNode payload, int attempt) {
        var value = payload.path("text");
        if (payload.size() != 1 || !value.isString()) {
            throw new IllegalArgumentException("Expected text");
        }
        String text = value.stringValue();
        if (text.isBlank() || text.getBytes(StandardCharsets.UTF_8).length > 65536) {
            throw new IllegalArgumentException("Invalid text length");
        }
        return Map.of("length", text.codePointCount(0, text.length()),
                "words", Math.toIntExact(WORD.matcher(text).results().count()),
                "lines", Math.toIntExact(text.lines().count()));
    }
}
