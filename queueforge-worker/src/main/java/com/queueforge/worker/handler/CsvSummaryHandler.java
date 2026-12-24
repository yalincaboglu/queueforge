package com.queueforge.worker.handler;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Map;

import com.queueforge.common.CsvColumn;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

@Component
public class CsvSummaryHandler implements JobHandler {
    @Override
    public String type() {
        return "CSV_SUMMARY";
    }

    @Override
    public Map<String, Number> handle(JsonNode payload, int attempt) {
        if (payload.size() != 2 || !payload.path("csv").isString() || !payload.path("column").isString()) {
            throw new IllegalArgumentException("Expected csv and column strings");
        }
        var summary = new Summary();
        CsvColumn.read(payload.get("csv").stringValue(), payload.get("column").stringValue(), summary::add);
        return summary.result();
    }

    private static final class Summary {
        private int rows;
        private BigDecimal sum = BigDecimal.ZERO;

        void add(BigDecimal value) {
            rows++;
            sum = sum.add(value);
        }

        Map<String, Number> result() {
            BigDecimal average = sum.divide(BigDecimal.valueOf(rows), 6, RoundingMode.HALF_UP);
            return Map.of("rowCount", rows, "sum", sum, "average", average);
        }
    }
}
