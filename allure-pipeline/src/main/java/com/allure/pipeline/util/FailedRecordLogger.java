package com.allure.pipeline.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.Instant;

/**
 * Logs every failed or skipped record to a CSV file with:
 *   record_type, row_reference, error_reason, timestamp
 */
public class FailedRecordLogger {

    private static final Logger log = LoggerFactory.getLogger(FailedRecordLogger.class);
    private final PrintWriter writer;

    public FailedRecordLogger(String outputPath) {
        try {
            // Ensure output directory exists
            java.io.File file = new java.io.File(outputPath);
            file.getParentFile().mkdirs();
            writer = new PrintWriter(new FileWriter(file, false));
            writer.println("record_type,row_reference,error_reason,timestamp");
            writer.flush();
        } catch (IOException e) {
            throw new RuntimeException("Cannot open failed-record log: " + outputPath, e);
        }
    }

    /**
     * Log a failed or skipped record.
     *
     * @param recordType  "PRODUCT" or "ORDER" or "CUSTOMER"
     * @param rowRef      The identifier (SKU, order_id, email, CSV row index)
     * @param reason      Human-readable reason for failure/skip
     */
    public synchronized void log(String recordType, String rowRef, String reason) {
        String timestamp = Instant.now().toString();
        // Escape commas in reason field
        String safeReason = reason.replace("\"", "'").replace(",", ";");
        writer.printf("\"%s\",\"%s\",\"%s\",\"%s\"%n",
                recordType, rowRef, safeReason, timestamp);
        writer.flush();
        log.warn("FAILED [{}] row={} reason={}", recordType, rowRef, reason);
    }

    public void close() {
        if (writer != null) writer.close();
    }
}
