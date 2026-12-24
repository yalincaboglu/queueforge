package com.queueforge.worker;

import java.math.BigDecimal;
import java.util.Map;

import com.queueforge.worker.handler.CsvSummaryHandler;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CsvSummaryHandlerTest {
    private final CsvSummaryHandler handler = new CsvSummaryHandler();

    @Test
    void countsLogicalRowsAndParsesEscapesBomAndSignedDecimals() {
        String csv = "\uFEFFitem,amount\r\n\"blue, \"\"large\"\"\",0.1\r\n\"two\r\nlines\",0.2\r\nrefund,-0.05\r\n";
        var expected = Map.of("rowCount", 3, "sum", new BigDecimal("0.25"), "average", new BigDecimal("0.083333"));
        assertEquals(expected, summarize(csv));
        assertEquals(expected, summarize(csv));
    }

    @Test
    void keepsExactSumAndRoundsHalfUp() {
        var result = summarize("amount\n-0.000001\n0\n");
        assertEquals(new BigDecimal("-0.000001"), result.get("sum"));
        assertEquals(new BigDecimal("-0.000001"), result.get("average"));
        assertEquals(new BigDecimal("0.3"), summarize("amount\n0.1\n0.2").get("sum"));
    }

    @Test
    void rejectsMalformedOrAmbiguousData() {
        for (String input : new String[]{"", "amount", "name\nitem", "amount,amount\n1,2", "amount,\n1,x",
                "amount\n1\n\n2", "amount\n\"unfinished", "amount\n\"1\"x", "item,amount\nx",
                "amount\n1,2", "amount\nNaN", "amount\n1e1000000", "amount\n" + "1".repeat(65),
                "amount\n1\nbad", "amount\n\u0000", "amount\n1\n" + "x".repeat(262144)}) {
            assertThrows(IllegalArgumentException.class, () -> summarize(input));
        }
    }

    private Map<String, Number> summarize(String csv) {
        var payload = JsonMapper.shared().createObjectNode().put("csv", csv).put("column", "amount");
        return handler.handle(payload, 1);
    }
}
