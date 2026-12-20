package com.ecommerce.analytics;

import java.util.ArrayList;
import java.util.List;

/**
 * Quote-aware CSV line parser (RFC 4180 subset) shared by all MapReduce mappers.
 * Avoids naive String.split(",") breakage when fields contain commas inside quotes.
 */
public final class CsvParser {
    private CsvParser() {}

    public static String[] parseLine(String line) {
        if (line == null || line.isEmpty()) {
            return new String[0];
        }
        List<String> fields = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        int len = line.length();

        for (int i = 0; i < len; i++) {
            char ch = line.charAt(i);
            if (inQuotes) {
                if (ch == '"') {
                    if (i + 1 < len && line.charAt(i + 1) == '"') {
                        current.append('"');
                        i++;
                    } else {
                        inQuotes = false;
                    }
                } else {
                    current.append(ch);
                }
            } else {
                if (ch == '"') {
                    inQuotes = true;
                } else if (ch == ',') {
                    fields.add(current.toString().trim());
                    current.setLength(0);
                } else {
                    current.append(ch);
                }
            }
        }
        fields.add(current.toString().trim());
        return fields.toArray(new String[0]);
    }
}
