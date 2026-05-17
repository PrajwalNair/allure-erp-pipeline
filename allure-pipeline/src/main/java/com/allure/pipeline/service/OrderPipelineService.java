package com.allure.pipeline.service;

import com.allure.pipeline.util.FailedRecordLogger;
import com.allure.pipeline.util.RateLimiter;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.Pattern;

/**
 * Orders Pipeline:
 *   Read CSV → Filter (refunded/test) → Parse line items →
 *   Validate → Convert currency → Adjust loyalty/gift card →
 *   Customer lookup/create → Order dedup → POST order →
 *   High-value alert → Log
 *
 * Data quality issues handled:
 *  - Mixed date formats: ISO 8601, MM/DD/YYYY HH:mm, DD-MM-YYYY, Unix epoch
 *  - payment_status normalised to lowercase (PAID → paid, Partially Paid → partial)
 *  - Currency symbols stripped from price fields (₹)
 *  - Multi-currency (USD/EUR → INR)
 *  - Refunded orders → skipped
 *  - Test orders (customer = Unknown, note contains 'test order') → skipped
 *  - Duplicate order_id within file → skip second occurrence
 *  - Null-SKU line items → removed; if all gone → skip order
 *  - Phone in scientific notation → converted to string
 *  - loyalty_points_used: 1 point = ₹1 deducted from total
 *  - gift_card_applied: deducted from total (must not exceed total)
 *  - Invalid email format → skip order
 *  - customer_first_name = 'Unknown' → skip order
 */
public class OrderPipelineService {

    private static final Logger log = LoggerFactory.getLogger(OrderPipelineService.class);

    // High-value threshold in INR
    private static final double HIGH_VALUE_THRESHOLD = 15_000.0;
    private static final double USD_TO_INR = 83.50;
    private static final double EUR_TO_INR = 90.75;

    // Valid email pattern
    private static final Pattern EMAIL_PATTERN = Pattern.compile("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$");

    // Date formatters
    private static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ISO_OFFSET_DATE_TIME;
    private static final DateTimeFormatter ERP_OUTPUT_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final ERPClient erpClient;
    private final FailedRecordLogger failedLogger;

    public OrderPipelineService(String baseUrl, AuthService authService,
                                 RateLimiter rateLimiter, FailedRecordLogger failedLogger) {
        this.erpClient = new ERPClient(baseUrl, authService, rateLimiter);
        this.failedLogger = failedLogger;
    }

    public int[] run(String csvPath) {
        int pushed = 0, skipped = 0, failed = 0;
        Set<String> seenOrderIds = new HashSet<>();

        try (Reader reader = new InputStreamReader(new FileInputStream(csvPath), StandardCharsets.UTF_8);
             CSVParser parser = CSVFormat.DEFAULT.withFirstRecordAsHeader().withTrim().parse(reader)) {

            for (CSVRecord record : parser) {
                long rowNum = record.getRecordNumber();
                String orderId = getField(record, "order_id", "");
                String orderName = getField(record, "order_name", "");
                String rowRef = "row=" + rowNum + " order=" + orderId;

                try {
                    // ---- 1. Required: order_id ----
                    if (isBlank(orderId)) {
                        failedLogger.log("ORDER", "row=" + rowNum, "order_id is blank");
                        failed++;
                        continue;
                    }

                    // ---- 2. Filter: Refunded orders ----
                    String paymentStatus = getField(record, "payment_status", "").trim();
                    if (paymentStatus.equalsIgnoreCase("refunded")) {
                        log.info("Skipping refunded order: {}", orderName);
                        failedLogger.log("ORDER", rowRef, "Payment status is 'refunded' — not pushed to ERP per client requirement");
                        skipped++;
                        continue;
                    }

                    // ---- 3. Filter: Test orders ----
                    String customerFirst = getField(record, "customer_first_name", "");
                    String note = getField(record, "note", "").toLowerCase();
                    if (customerFirst.equalsIgnoreCase("Unknown") || note.contains("test order")) {
                        log.info("Skipping test order: {}", orderName);
                        failedLogger.log("ORDER", rowRef, "Test order detected (customer=Unknown or note contains 'test order') — skipped");
                        skipped++;
                        continue;
                    }

                    // ---- 4. Dedup within file ----
                    if (seenOrderIds.contains(orderId)) {
                        log.info("Duplicate order_id {} in source file — skipping second occurrence.", orderId);
                        failedLogger.log("ORDER", rowRef, "Duplicate order_id in source file — second occurrence skipped");
                        skipped++;
                        continue;
                    }
                    seenOrderIds.add(orderId);

                    // ---- 5. Customer email validation ----
                    String email = getField(record, "customer_email", "");
                    if (!EMAIL_PATTERN.matcher(email).matches()) {
                        failedLogger.log("ORDER", rowRef, "Invalid or missing customer email: '" + email + "'");
                        failed++;
                        continue;
                    }

                    // ---- 6. Normalise payment_status ----
                    String normalizedStatus = normalisePaymentStatus(paymentStatus);
                    if (normalizedStatus == null) {
                        failedLogger.log("ORDER", rowRef, "Unknown payment_status: '" + paymentStatus + "'");
                        failed++;
                        continue;
                    }

                    // ---- 7. Parse and normalise date ----
                    String rawDate = getField(record, "created_at", "");
                    String isoDate = parseToISO8601(rawDate);
                    if (isoDate == null) {
                        failedLogger.log("ORDER", rowRef, "Cannot parse date: '" + rawDate + "'");
                        failed++;
                        continue;
                    }

                    // ---- 8. Currency and price conversion ----
                    String currency = getField(record, "currency", "INR");
                    double totalPrice    = parsePrice(getField(record, "total_price", "0"));
                    double totalShipping = parsePrice(getField(record, "total_shipping", "0"));
                    double totalTax      = parsePrice(getField(record, "total_tax", "0"));
                    double totalDiscounts= parsePrice(getField(record, "total_discounts", "0"));

                    // Convert all amounts to INR
                    totalPrice     = convertToINR(totalPrice, currency);
                    totalShipping  = convertToINR(totalShipping, currency);
                    totalTax       = convertToINR(totalTax, currency);
                    totalDiscounts = convertToINR(totalDiscounts, currency);

                    // ---- 9. Parse line items ----
                    String lineItemsRaw = getField(record, "line_items", "[]");
                    List<Map<String, Object>> lineItems = parseLineItems(lineItemsRaw, currency);

                    if (lineItems.isEmpty()) {
                        failedLogger.log("ORDER", rowRef, "No valid line items after parsing/null-SKU removal");
                        failed++;
                        continue;
                    }

                    // Log removed null-SKU items
                    int parsedCount = countRawLineItems(lineItemsRaw);
                    if (parsedCount > lineItems.size()) {
                        failedLogger.log("ORDER", rowRef,
                                "null SKU removed from order " + orderName + " — " + (parsedCount - lineItems.size()) + " item(s) dropped");
                    }

                    // ---- 10. Loyalty points (1 point = ₹1) ----
                    int loyaltyPoints = parseInt(getField(record, "loyalty_points_used", "0"));

                    // ---- 11. Gift card amount ----
                    double giftCard = convertToINR(parsePrice(getField(record, "gift_card_applied", "0")), currency);
                    if (giftCard > totalPrice) {
                        log.warn("Gift card amount ({}) exceeds order total ({}) for order {}. Capping to order total.", giftCard, totalPrice, orderName);
                        failedLogger.log("ORDER", rowRef, "Gift card amount > order total — capped to order total");
                        giftCard = totalPrice;
                    }

                    // ---- 12. Phone: handle scientific notation ----
                    String phone = parsePhone(getField(record, "phone", ""));

                    // ---- 13. Customer lookup / create ----
                    String customerLast = getField(record, "customer_last_name", "");
                    ensureCustomerExists(email, customerFirst, customerLast, phone, rowRef);

                    // ---- 14. ERP order dedup check ----
                    JsonNode orderSearch = erpClient.get("/orders/search?source_order_id=" + orderId);
                    if (orderSearch.path("results").isArray() && orderSearch.path("results").size() > 0) {
                        log.info("Order {} already in ERP — skipping (idempotency).", orderId);
                        skipped++;
                        continue;
                    }

                    // ---- 15. Build POST payload ----
                    ObjectNode payload = erpClient.mapper.createObjectNode();
                    payload.put("source_order_id", orderId);
                    payload.put("order_name", orderName);
                    payload.put("created_at", isoDate);
                    payload.put("customer_email", email);
                    payload.put("customer_first_name", customerFirst);
                    payload.put("customer_last_name", customerLast);
                    payload.put("phone", phone);
                    payload.put("shipping_city", getField(record, "shipping_address_city", ""));
                    payload.put("shipping_country", getField(record, "shipping_address_country", ""));
                    payload.put("payment_status", normalizedStatus);
                    payload.put("currency", "INR"); // Always INR after conversion
                    payload.put("total_price", round2(totalPrice));
                    payload.put("total_shipping", round2(totalShipping));
                    payload.put("total_tax", round2(totalTax));
                    payload.put("total_discounts", round2(totalDiscounts));
                    payload.put("loyalty_points_used", loyaltyPoints);
                    payload.put("gift_card_amount", round2(giftCard));
                    payload.put("source_channel", normaliseChannel(getField(record, "source_channel", "web")));
                    payload.put("note", getField(record, "note", ""));

                    ArrayNode lineItemsNode = erpClient.mapper.valueToTree(lineItems);
                    payload.set("line_items", lineItemsNode);

                    // ---- 16. POST order to ERP ----
                    JsonNode postResult = erpClient.post("/orders", payload);
                    int httpStatus = postResult.path("_http_status").asInt();

                    if (httpStatus == 201) {
                        String erpOrderId = postResult.path("erp_order_id").asText();
                        log.info("Order {} created. ERP ID: {}", orderId, erpOrderId);
                        pushed++;

                        // ---- 17. High-value alert ----
                        double effectiveTotal = totalPrice - loyaltyPoints - giftCard;
                        if (effectiveTotal > HIGH_VALUE_THRESHOLD) {
                            log.warn("*** HIGH-VALUE ORDER ALERT *** Order: {} | Customer: {} {} | Total: ₹{} | ERP ID: {}",
                                    orderName, customerFirst, customerLast, round2(effectiveTotal), erpOrderId);
                            // In production this would fire a Slack/email webhook — logged here for demo
                        }

                    } else if (httpStatus == 409) {
                        log.info("Order {} already exists (409) — duplicate skipped.", orderId);
                        skipped++;
                    } else if (httpStatus == 422) {
                        failedLogger.log("ORDER", rowRef, "ERP 422 validation: " + postResult.path("details").toString());
                        failed++;
                    } else {
                        failedLogger.log("ORDER", rowRef, "Unexpected ERP response: HTTP " + httpStatus);
                        failed++;
                    }

                } catch (Exception e) {
                    failedLogger.log("ORDER", rowRef, "Exception: " + e.getMessage());
                    log.error("Exception processing {}: {}", rowRef, e.getMessage(), e);
                    failed++;
                }
            }

        } catch (IOException e) {
            log.error("Failed to read orders CSV: {}", e.getMessage(), e);
        }

        return new int[]{pushed, skipped, failed};
    }

    // ---- Customer lookup / create ----

    private void ensureCustomerExists(String email, String firstName, String lastName, String phone, String rowRef) {
        try {
            JsonNode searchResult = erpClient.get("/customers/search?email=" + email);
            JsonNode results = searchResult.path("results");
            if (results.isArray() && results.size() > 0) {
                log.debug("Customer {} already exists in ERP.", email);
                return; // already exists
            }

            // Create customer
            ObjectNode payload = erpClient.mapper.createObjectNode();
            payload.put("first_name", firstName);
            payload.put("last_name", lastName);
            payload.put("email", email);
            payload.put("phone", phone);

            JsonNode createResult = erpClient.post("/customers", payload);
            int status = createResult.path("_http_status").asInt();
            if (status == 201) {
                log.info("Customer {} created. ERP ID: {}", email, createResult.path("erp_customer_id").asText());
            } else if (status == 409) {
                log.info("Customer {} already exists (race condition, 409) — skipped.", email);
            } else {
                failedLogger.log("CUSTOMER", "email=" + email, "Failed to create customer: HTTP " + status);
            }
        } catch (Exception e) {
            failedLogger.log("CUSTOMER", "email=" + email + " | " + rowRef, "Customer lookup/create exception: " + e.getMessage());
        }
    }

    // ---- Helpers ----

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> parseLineItems(String raw, String currency) {
        List<Map<String, Object>> result = new ArrayList<>();
        if (raw == null || raw.isBlank() || raw.equals("[]")) return result;
        try {
            List<Map<String, Object>> items = erpClient.mapper.readValue(raw, new TypeReference<>() {});
            for (Map<String, Object> item : items) {
                Object skuObj = item.get("sku");
                if (skuObj == null || skuObj.toString().isBlank() || skuObj.toString().equals("null")) {
                    continue; // null-SKU removal per spec
                }
                // Convert unit_price to INR
                double unitPrice = toDouble(item.get("unit_price"));
                double discount  = toDouble(item.get("discount"));
                double tax       = toDouble(item.get("tax"));
                Map<String, Object> converted = new LinkedHashMap<>(item);
                converted.put("unit_price", round2(convertToINR(unitPrice, currency)));
                converted.put("discount",   round2(convertToINR(discount, currency)));
                converted.put("tax",        round2(convertToINR(tax, currency)));
                result.add(converted);
            }
        } catch (Exception e) {
            log.error("Failed to parse line_items: {}", e.getMessage());
        }
        return result;
    }

    private int countRawLineItems(String raw) {
        if (raw == null || raw.isBlank() || raw.equals("[]")) return 0;
        try {
            List<?> items = erpClient.mapper.readValue(raw, List.class);
            return items.size();
        } catch (Exception e) { return 0; }
    }

    static String parseToISO8601(String raw) {
        if (raw == null || raw.isBlank()) return null;
        raw = raw.trim();

        // Already ISO 8601
        try { ZonedDateTime.parse(raw, ISO_FORMATTER); return raw; } catch (DateTimeParseException ignored) {}

        // Unix epoch (numeric string like 1732183200)
        try {
            long epoch = Long.parseLong(raw);
            return ERP_OUTPUT_FORMATTER.format(Instant.ofEpochSecond(epoch).atZone(ZoneOffset.UTC));
        } catch (NumberFormatException ignored) {}

        // MM/DD/YYYY H:mm
        try {
            SimpleDateFormat sdf = new SimpleDateFormat("MM/dd/yyyy H:mm");
            sdf.setTimeZone(java.util.TimeZone.getTimeZone("Asia/Kolkata"));
            Date d = sdf.parse(raw);
            return ERP_OUTPUT_FORMATTER.format(d.toInstant().atZone(ZoneOffset.UTC));
        } catch (Exception ignored) {}

        // DD/MM/YYYY HH:mm
        try {
            SimpleDateFormat sdf = new SimpleDateFormat("dd/MM/yyyy HH:mm");
            sdf.setTimeZone(java.util.TimeZone.getTimeZone("Asia/Kolkata"));
            Date d = sdf.parse(raw);
            return ERP_OUTPUT_FORMATTER.format(d.toInstant().atZone(ZoneOffset.UTC));
        } catch (Exception ignored) {}

        // DD-MM-YYYY
        try {
            SimpleDateFormat sdf = new SimpleDateFormat("dd-MM-yyyy");
            sdf.setTimeZone(java.util.TimeZone.getTimeZone("Asia/Kolkata"));
            Date d = sdf.parse(raw);
            return ERP_OUTPUT_FORMATTER.format(d.toInstant().atZone(ZoneOffset.UTC));
        } catch (Exception ignored) {}

        return null; // unparseable
    }

    static String normalisePaymentStatus(String raw) {
        if (raw == null) return null;
        return switch (raw.trim().toLowerCase()) {
            case "paid"           -> "paid";
            case "partial", "partially paid" -> "partial";
            case "pending"        -> "pending";
            default               -> null;
        };
    }

    static String normaliseChannel(String raw) {
        if (raw == null) return "web";
        return switch (raw.trim().toLowerCase()) {
            case "web"       -> "web";
            case "instagram" -> "instagram";
            case "manual"    -> "manual";
            case "pos"       -> "pos";
            default          -> "web";
        };
    }

    static String parsePhone(String raw) {
        if (raw == null || raw.isBlank()) return "";
        try {
            // Scientific notation phone (e.g. 9.19E+09)
            double d = Double.parseDouble(raw);
            return String.valueOf((long) d);
        } catch (NumberFormatException e) {
            return raw.replaceAll("\\s", ""); // Remove spaces from phone
        }
    }

    static double parsePrice(String raw) {
        if (raw == null || raw.isBlank()) return 0;
        try { return Double.parseDouble(raw.replaceAll("[₹$€,\\s]", "").trim()); }
        catch (NumberFormatException e) { return 0; }
    }

    static double convertToINR(double amount, String currency) {
        return switch (currency.toUpperCase()) {
            case "USD" -> Math.round(amount * USD_TO_INR * 100.0) / 100.0;
            case "EUR" -> Math.round(amount * EUR_TO_INR * 100.0) / 100.0;
            default    -> amount;
        };
    }

    static double round2(double v) { return Math.round(v * 100.0) / 100.0; }

    static double toDouble(Object obj) {
        if (obj == null) return 0;
        try { return Double.parseDouble(obj.toString()); } catch (Exception e) { return 0; }
    }

    static int parseInt(String s) {
        try { return Integer.parseInt(s.trim()); } catch (Exception e) { return 0; }
    }

    static boolean isBlank(String s) { return s == null || s.isBlank(); }

    static String getField(CSVRecord record, String field, String defaultVal) {
        try {
            String v = record.get(field);
            return (v == null || v.isBlank() || v.equalsIgnoreCase("NaN")) ? defaultVal : v.trim();
        } catch (Exception e) { return defaultVal; }
    }
}
