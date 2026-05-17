package com.allure.pipeline.service;

import com.allure.pipeline.util.FailedRecordLogger;
import com.allure.pipeline.util.RateLimiter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Products Pipeline:
 *   Read CSV → Validate → Transform → Dedup check (GET) → POST → Log
 *
 * Data quality issues handled:
 *  - HTML tags stripped from description
 *  - status normalised to lowercase (ACTIVE → active)
 *  - archived status → skipped
 *  - weight converted to grams (kg → *1000, lbs → *453)
 *  - price with currency symbols stripped (₹, $, €)
 *  - barcode in scientific notation → converted to long string
 *  - category separator > changed to /
 *  - tags delimited string → array
 *  - compare_at_price < price → flagged and nulled out
 *  - image_url starting with http:// → rejected
 *  - duplicate rows (same product_id + sku) → skip second occurrence
 *  - negative inventory → set to 0 and flag
 *  - USD-priced products → convert to INR (1 USD=83.50, 1 EUR=90.75)
 *  - GIFTCARD weight=0 → allowed per API spec
 */
public class ProductPipelineService {

    private static final Logger log = LoggerFactory.getLogger(ProductPipelineService.class);

    // Currency conversion rates
    static final double USD_TO_INR = 83.50;
    static final double EUR_TO_INR = 90.75;

    private final ERPClient erpClient;
    private final FailedRecordLogger failedLogger;

    public ProductPipelineService(String baseUrl, AuthService authService,
                                   RateLimiter rateLimiter, FailedRecordLogger failedLogger) {
        this.erpClient = new ERPClient(baseUrl, authService, rateLimiter);
        this.failedLogger = failedLogger;
    }

    /**
     * Run the products pipeline.
     * @return int[] { pushed, skipped, failed }
     */
    public int[] run(String csvPath) {
        int pushed = 0, skipped = 0, failed = 0;
        Set<String> seenSkus = new HashSet<>(); // dedup within file

        try (Reader reader = new InputStreamReader(new FileInputStream(csvPath), StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.withFirstRecordAsHeader().withTrim().parse(reader)) {

            for (CSVRecord record : parser) {
                long rowNum = record.getRecordNumber();
                String sku = record.get("sku");
                String rowRef = "row=" + rowNum + " sku=" + sku;

                try {
                    // ---- 1. Validate required fields ----
                    if (isBlank(sku)) {
                        failedLogger.log("PRODUCT", "row=" + rowNum, "SKU is blank");
                        failed++;
                        continue;
                    }

                    // ---- 2. Dedup within file (same SKU seen twice = skip second) ----
                    if (seenSkus.contains(sku)) {
                        log.info("Duplicate SKU in file, skipping: {}", sku);
                        failedLogger.log("PRODUCT", rowRef, "Duplicate SKU in source file — second occurrence skipped");
                        skipped++;
                        continue;
                    }
                    seenSkus.add(sku);

                    // ---- 3. Status validation ----
                    String status = record.get("status").trim().toLowerCase();
                    if (status.equals("archived")) {
                        log.info("Skipping archived product: {}", sku);
                        failedLogger.log("PRODUCT", rowRef, "Status is 'archived' — not pushed to ERP");
                        skipped++;
                        continue;
                    }
                    if (!status.equals("active") && !status.equals("draft")) {
                        failedLogger.log("PRODUCT", rowRef, "Invalid status: '" + status + "' — must be active or draft");
                        failed++;
                        continue;
                    }

                    // ---- 4. Price parsing (strip currency symbols, convert if non-INR) ----
                    String currency = getField(record, "currency", "INR");
                    double price = parsePrice(record.get("price_inr"));
                    if (price <= 0) {
                        // Gift cards allowed at 500 INR
                        if (!sku.startsWith("GIFTCARD")) {
                            failedLogger.log("PRODUCT", rowRef, "Price is 0 or negative");
                            failed++;
                            continue;
                        }
                    }
                    price = convertToINR(price, currency);

                    double compareAtPrice = 0;
                    String compareRaw = getField(record, "compare_at_price_inr", "");
                    if (!isBlank(compareRaw)) {
                        compareAtPrice = convertToINR(parsePrice(compareRaw), currency);
                        if (compareAtPrice > 0 && compareAtPrice < price) {
                            // compare_at_price must be >= price — null it out and warn
                            log.warn("compare_at_price ({}) < price ({}) for SKU {} — omitting compare_at_price", compareAtPrice, price, sku);
                            failedLogger.log("PRODUCT", rowRef, "compare_at_price < price — compare_at_price dropped");
                            compareAtPrice = 0; // omit
                        }
                    }

                    double costPerItem = 0;
                    String costRaw = getField(record, "cost_per_item_inr", "");
                    if (!isBlank(costRaw)) costPerItem = convertToINR(parsePrice(costRaw), currency);

                    // ---- 5. Weight conversion to grams ----
                    String weightUnit = getField(record, "weight_unit", "grams").trim().toLowerCase();
                    double weightRaw = parseDouble(getField(record, "weight", "0"));
                    int weightGrams;
                    if (sku.startsWith("GIFTCARD")) {
                        weightGrams = 0; // gift cards can be 0 per spec
                    } else {
                        weightGrams = convertWeightToGrams(weightRaw, weightUnit);
                        if (weightGrams <= 0) {
                            failedLogger.log("PRODUCT", rowRef, "weight_grams <= 0 — non-gift-card product must have positive weight");
                            failed++;
                            continue;
                        }
                    }

                    // ---- 6. Inventory quantity ----
                    int inventory = parseInt(getField(record, "inventory_quantity", "0"));
                    if (inventory < 0) {
                        log.warn("Negative inventory for SKU {} — setting to 0", sku);
                        failedLogger.log("PRODUCT", rowRef, "Negative inventory (" + inventory + ") corrected to 0");
                        inventory = 0;
                    }

                    // ---- 7. Category: fix > separator ----
                    String category = getField(record, "category", "").replace(" > ", "/").replace(">", "/");
                    if (isBlank(category)) {
                        failedLogger.log("PRODUCT", rowRef, "Category is blank");
                        failed++;
                        continue;
                    }

                    // ---- 8. Tags: semicolon/pipe delimited string → array ----
                    String tagsRaw = getField(record, "tags", "");
                    List<String> tags = parseTags(tagsRaw);

                    // ---- 9. Vendor ----
                    String vendor = getField(record, "vendor", "");
                    if (isBlank(vendor)) {
                        failedLogger.log("PRODUCT", rowRef, "Vendor is blank");
                        failed++;
                        continue;
                    }

                    // ---- 10. Description: strip HTML tags ----
                    String description = stripHtml(getField(record, "description", ""));

                    // ---- 11. Barcode: handle scientific notation ----
                    String barcode = null;
                    String barcodeRaw = getField(record, "barcode", "");
                    if (!isBlank(barcodeRaw)) {
                        barcode = parseBarcode(barcodeRaw);
                        // Validate 12 or 13 digits
                        if (barcode != null && !barcode.matches("\\d{12,13}")) {
                            log.warn("Invalid barcode '{}' for SKU {} — omitting", barcode, sku);
                            failedLogger.log("PRODUCT", rowRef, "Barcode not 12-13 digits ('" + barcode + "') — omitted");
                            barcode = null;
                        }
                    }

                    // ---- 12. Image URL: must start with https ----
                    String imageUrl = getField(record, "image_url", "");
                    if (!isBlank(imageUrl) && imageUrl.startsWith("http://")) {
                        log.warn("Image URL uses http:// for SKU {} — omitting", sku);
                        failedLogger.log("PRODUCT", rowRef, "image_url uses http:// (not https://) — omitted");
                        imageUrl = null;
                    }

                    // ---- 13. Title ----
                    String title = getField(record, "title", "");
                    if (isBlank(title)) {
                        failedLogger.log("PRODUCT", rowRef, "Title is blank");
                        failed++;
                        continue;
                    }

                    // ---- 14. ERP dedup check (GET /products/search?sku=...) ----
                    JsonNode searchResult = erpClient.get("/products/search?sku=" + sku);
                    JsonNode results = searchResult.path("results");
                    if (results.isArray() && results.size() > 0) {
                        log.info("Product SKU {} already exists in ERP — skipping (idempotency).", sku);
                        skipped++;
                        continue;
                    }

                    // ---- 15. Build POST payload ----
                    ObjectNode payload = erpClient.mapper.createObjectNode();
                    payload.put("sku", sku);
                    payload.put("title", title);
                    payload.put("variant_title", getField(record, "variant_title", "Default"));
                    payload.put("price", price);
                    if (compareAtPrice >= price) payload.put("compare_at_price", compareAtPrice);
                    if (costPerItem > 0) payload.put("cost_per_item", costPerItem);
                    payload.put("inventory_quantity", inventory);
                    payload.put("weight_grams", weightGrams);
                    payload.put("category", category);
                    payload.set("tags", erpClient.mapper.valueToTree(tags));
                    payload.put("vendor", vendor);
                    payload.put("status", status);
                    if (barcode != null) payload.put("barcode", barcode);
                    if (!isBlank(imageUrl)) payload.put("image_url", imageUrl);
                    if (!isBlank(description)) payload.put("description", description);

                    // ---- 16. POST to ERP ----
                    JsonNode postResult = erpClient.post("/products", payload);
                    int httpStatus = postResult.path("_http_status").asInt();

                    if (httpStatus == 201) {
                        log.info("Product {} created. ERP ID: {}", sku, postResult.path("erp_product_id").asText());
                        pushed++;
                    } else if (httpStatus == 409) {
                        log.info("Product {} already exists (409) — duplicate skipped.", sku);
                        skipped++;
                    } else if (httpStatus == 422) {
                        String details = postResult.path("details").toString();
                        failedLogger.log("PRODUCT", rowRef, "ERP 422 validation failed: " + details);
                        failed++;
                    } else {
                        failedLogger.log("PRODUCT", rowRef, "Unexpected ERP response: HTTP " + httpStatus);
                        failed++;
                    }

                } catch (Exception e) {
                    failedLogger.log("PRODUCT", rowRef, "Exception: " + e.getMessage());
                    failed++;
                }
            }
        } catch (IOException e) {
            log.error("Failed to read products CSV: {}", e.getMessage(), e);
        }

        return new int[]{pushed, skipped, failed};
    }

    // ---- Helpers ----

    static double parsePrice(String raw) {
        if (raw == null || raw.isBlank()) return 0;
        // Strip currency symbols and whitespace
        return Double.parseDouble(raw.replaceAll("[₹$€,\\s]", "").trim());
    }

    static double convertToINR(double amount, String currency) {
        return switch (currency.toUpperCase()) {
            case "USD" -> Math.round(amount * USD_TO_INR * 100.0) / 100.0;
            case "EUR" -> Math.round(amount * EUR_TO_INR * 100.0) / 100.0;
            default    -> amount; // INR — no conversion
        };
    }

    static int convertWeightToGrams(double weight, String unit) {
        return switch (unit) {
            case "kg", "kgs", "kilogram", "kilograms" -> (int) Math.round(weight * 1000);
            case "lbs", "lb", "pound", "pounds"        -> (int) Math.round(weight * 453.592);
            default                                     -> (int) Math.round(weight); // already grams
        };
    }

    static String parseBarcode(String raw) {
        if (raw == null || raw.isBlank()) return null;
        try {
            // Handle scientific notation like 8.901235E12
            double d = Double.parseDouble(raw);
            return String.valueOf((long) d);
        } catch (NumberFormatException e) {
            return raw.trim();
        }
    }

    static List<String> parseTags(String raw) {
        if (raw == null || raw.isBlank()) return List.of();
        return Arrays.stream(raw.split("[;|,]"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    static String stripHtml(String raw) {
        if (raw == null) return "";
        return raw.replaceAll("<[^>]+>", "").trim();
    }

    static boolean isBlank(String s) { return s == null || s.isBlank(); }

    static double parseDouble(String s) {
        try { return Double.parseDouble(s.trim()); } catch (Exception e) { return 0; }
    }

    static int parseInt(String s) {
        try { return Integer.parseInt(s.trim()); } catch (Exception e) { return 0; }
    }

    static String getField(CSVRecord record, String field, String defaultVal) {
        try {
            String v = record.get(field);
            return (v == null || v.isBlank() || v.equalsIgnoreCase("NaN")) ? defaultVal : v.trim();
        } catch (Exception e) { return defaultVal; }
    }
}
