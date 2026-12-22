package com.queueforge.worker;

import java.util.Map;

import com.queueforge.worker.handler.DemoDelayHandler;
import com.queueforge.worker.handler.TextStatsHandler;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HandlerTest {
    private final JsonMapper json = JsonMapper.shared();

    @Test
    void countsUnicodeCodePointsWordsAndLines() {
        var payload = json.createObjectNode().put("text", "İyi  gün\r\n🐈");
        assertEquals(Map.of("length", 11, "words", 3, "lines", 2), new TextStatsHandler().handle(payload, 1));
    }

    @Test
    void enforcesByteAndDelayLimits() throws InterruptedException {
        var stats = new TextStatsHandler();
        assertThrows(IllegalArgumentException.class,
                () -> stats.handle(json.createObjectNode().put("text", "ş".repeat(32769)), 1));
        var delay = new DemoDelayHandler();
        assertEquals(Map.of("seconds", 0), delay.handle(json.createObjectNode().put("seconds", 0), 1));
        assertThrows(IllegalArgumentException.class,
                () -> delay.handle(json.createObjectNode().put("seconds", -1), 1));
    }
}
