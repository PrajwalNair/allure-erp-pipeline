package com.allure.pipeline.service;

import com.allure.pipeline.util.RateLimiter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Low-level ERP HTTP client.
 *
 * Handles:
 *  - Bearer token injection (with auto-refresh on 401)
 *  - Rate limiting (acquire slot before every call)
 *  - 429 back-off and retry
 *  - 500/503 exponential backoff retry (up to 3 attempts)
 *  - HTTP 200 body-error trap ("status":"error")
 */
public class ERPClient {

    private static final Logger log = LoggerFactory.getLogger(ERPClient.class);
    static final MediaType JSON = MediaType.get("application/json; charset=utf-8");

    private final String baseUrl;
    private final AuthService authService;
    private final RateLimiter rateLimiter;
    private final OkHttpClient httpClient;
    protected final ObjectMapper mapper = new ObjectMapper();

    public ERPClient(String baseUrl, AuthService authService, RateLimiter rateLimiter) {
        this.baseUrl = baseUrl;
        this.authService = authService;
        this.rateLimiter = rateLimiter;
        this.httpClient = new OkHttpClient.Builder()
                .connectTimeout(java.time.Duration.ofSeconds(15))
                .readTimeout(java.time.Duration.ofSeconds(30))
                .build();
    }

    /** HTTP GET with full error handling. Returns parsed JSON. */
    public JsonNode get(String path) throws IOException {
        return executeWithRetry(path, null);
    }

    /** HTTP POST with full error handling. Returns parsed JSON. */
    public JsonNode post(String path, Object bodyObject) throws IOException {
        String bodyStr = mapper.writeValueAsString(bodyObject);
        return executeWithRetry(path, bodyStr);
    }

    private JsonNode executeWithRetry(String path, String jsonBody) throws IOException {
        int attempts = 0;
        long backoffMs = 2000;

        while (true) {
            attempts++;
            rateLimiter.acquire();

            String token = authService.getValidToken();
            Request.Builder builder = new Request.Builder()
                    .url(baseUrl + path)
                    .header("Authorization", "Bearer " + token)
                    .header("Content-Type", "application/json");

            if (jsonBody != null) {
                builder.post(RequestBody.create(jsonBody, JSON));
            } else {
                builder.get();
            }

            try (Response response = httpClient.newCall(builder.build()).execute()) {
                String responseBody = response.body() != null ? response.body().string() : "{}";
                int code = response.code();

                // 401 — token expired mid-run, refresh and retry (once)
                if (code == 401 && attempts <= 2) {
                    log.warn("401 Unauthorized on attempt {}. Refreshing token...", attempts);
                    authService.authenticate();
                    continue;
                }

                // 429 — rate limited
                if (code == 429) {
                    rateLimiter.backOffOnRateLimit();
                    continue; // retry after back-off
                }

                // 500 / 503 — server error, exponential backoff, max 3 retries
                if ((code == 500 || code == 503) && attempts <= 3) {
                    log.warn("Server error {} on attempt {}. Retrying in {}ms...", code, attempts, backoffMs);
                    sleep(backoffMs);
                    backoffMs *= 2;
                    continue;
                }

                JsonNode json = mapper.readTree(responseBody.isEmpty() ? "{}" : responseBody);

                // HTTP 200 body-error TRAP — check body even on 200
                if (code == 200 && json.has("status") && "error".equals(json.get("status").asText())) {
                    String msg = json.has("message") ? json.get("message").asText() : "Unknown body error";
                    int retryAfter = json.has("retry_after") ? json.get("retry_after").asInt() : 30;
                    if (attempts <= 3) {
                        log.warn("HTTP 200 body-error trap: '{}'. Retrying in {}s...", msg, retryAfter);
                        sleep(retryAfter * 1000L);
                        continue;
                    }
                    throw new IOException("HTTP 200 body error after retries: " + msg);
                }

                // Attach HTTP code to JSON for caller inspection
                return mapper.readTree(responseBody.isEmpty() ? "{}" : responseBody)
                        .deepCopy()
                        .<com.fasterxml.jackson.databind.node.ObjectNode>deepCopy()
                        .put("_http_status", code);
            } catch (IOException e) {
                if (attempts <= 3) {
                    log.warn("Network error on attempt {}: {}. Retrying in {}ms...", attempts, e.getMessage(), backoffMs);
                    sleep(backoffMs);
                    backoffMs *= 2;
                } else {
                    throw e;
                }
            }
        }
    }

    private void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
    }
}
