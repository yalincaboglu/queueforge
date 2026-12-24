package com.queueforge.common;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import java.util.regex.Pattern;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.DuplicateHeaderMode;

/** Shared wire-format validation. Only in-memory text is accepted. */
public final class CsvColumn {
    private static final int MAX_BYTES = 256 * 1024;
    private static final Pattern DECIMAL = Pattern.compile("[+-]?[0-9]+(?:\\.[0-9]+)?");
    private static final CSVFormat FORMAT = CSVFormat.RFC4180.builder()
            .setHeader()
            .setDuplicateHeaderMode(DuplicateHeaderMode.DISALLOW)
            .setAllowMissingColumnNames(false)
            .get();

    private CsvColumn() {
    }

    public static void read(String csv, String column, Consumer<BigDecimal> accept) {
        if (!validText(csv) || !validText(column) || csv.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid CSV input");
        }
        String content = csv.startsWith("\uFEFF") ? csv.substring(1) : csv;
        try (var parser = FORMAT.parse(new java.io.StringReader(content))) {
            var headers = parser.getHeaderNames();
            int index = headers.indexOf(column);
            if (index < 0 || headers.stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("Invalid CSV header");
            }
            for (var record : parser) {
                if (record.size() != headers.size()) {
                    throw new IllegalArgumentException("Inconsistent CSV row width");
                }
                String value = record.get(index).strip();
                if (value.length() > 64 || !DECIMAL.matcher(value).matches()) {
                    throw new IllegalArgumentException("Expected a decimal value");
                }
                accept.accept(new BigDecimal(value));
            }
            if (parser.getRecordNumber() == 0) {
                throw new IllegalArgumentException("Expected at least one data row");
            }
        } catch (IOException | UncheckedIOException ex) {
            throw new IllegalArgumentException("Malformed CSV");
        }
    }

    private static boolean validText(String value) {
        return value != null && !value.isBlank() && value.length() <= MAX_BYTES
                && StandardCharsets.UTF_8.newEncoder().canEncode(value)
                && value.chars().noneMatch(ch -> ch < 32 && ch != '\r' && ch != '\n' && ch != '\t');
    }
}
