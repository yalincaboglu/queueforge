package com.queueforge.api.job;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import tools.jackson.databind.cfg.JsonNodeFeature;
import tools.jackson.databind.json.JsonMapper;

final class JobRequestHash {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(JsonNodeFeature.WRITE_PROPERTIES_SORTED).build();

    private JobRequestHash() {
    }

    static String compute(CreateJobRequest request) {
        // Hash only validated job inputs, including the effective default attempt budget.
        var input = JSON.createObjectNode();
        input.put("type", request.type().name());
        input.put("maxAttempts", request.maxAttempts());
        input.set("payload", request.payload());
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(JSON.writeValueAsBytes(input));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 unavailable", unavailable);
        }
    }
}
