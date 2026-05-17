package com.allure.pipeline.service;

import com.allure.pipeline.util.RateLimiter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * Manages ERP authentication tokens.
 * Automatically refreshes the token before it expires.
 */
public class AuthService {

    private static final Logger log = LoggerFactory.getLogger(AuthService.class);
    private static final String CLIENT_ID = "allure_client";
    private static final String CLIENT_SECRET = "allure_secret_2026";
    private static final MediaType JSON = MediaType.get("application/json; charset=utf-8");

    private final String baseUrl;
    private final RateLimiter rateLimiter;
    private final OkHttpClient httpClient;
    private final ObjectMapper mapper = new ObjectMapper();

    private String accessToken;
    private Instant tokenExpiry;

    public AuthService(String baseUrl, RateLimiter rateLimiter) {
        this.baseUrl = baseUrl;
        this.rateLimiter = rateLimiter;
        this.httpClient = new OkHttpClient();
    }

    public boolean authenticate() {
        return refreshToken();
    }

    public String getValidToken() {
        if (accessToken == null || Instant.now().isAfter(tokenExpiry.minusSeconds(60))) {
            log.info("Token expired or near-expiry — refreshing...");
            if (!refreshToken()) {
                throw new RuntimeException("Failed to refresh ERP authentication token.");
            }
        }
        return accessToken;
    }

    private boolean refreshToken() {

        // 🧪 MOCK MODE (bypass ERP completely)
        if ("true".equalsIgnoreCase(System.getenv("MOCK_AUTH"))) {
            log.warn("MOCK AUTH ENABLED — skipping ERP /auth/token call");

            this.accessToken = "mock-token";
            this.tokenExpiry = Instant.now().plusSeconds(3600);

            return true;
        }

        rateLimiter.acquire();

        try {
            String body = mapper.writeValueAsString(
                    mapper.createObjectNode()
                            .put("client_id", CLIENT_ID)
                            .put("client_secret", CLIENT_SECRET));

            Request request = new Request.Builder()
                    .url(baseUrl + "/auth/token")
                    .post(RequestBody.create(body, JSON))
                    .build();

            try (Response response = httpClient.newCall(request).execute()) {
                String responseBody = response.body() != null ? response.body().string() : "";

                if (!response.isSuccessful()) {
                    log.error("Auth failed: HTTP {} — {}", response.code(), responseBody);
                    return false;
                }

                JsonNode json = mapper.readTree(responseBody);

                accessToken = json.get("access_token").asText();

                int expiresIn = json.has("expires_in")
                        ? json.get("expires_in").asInt()
                        : 3600;

                tokenExpiry = Instant.now().plusSeconds(expiresIn - 300);

                log.info("Token obtained. Expires in {}s (adjusted).", expiresIn - 300);

                return true;
            }

        } catch (Exception e) {
            log.error("Auth exception: {}", e.getMessage(), e);
            return false;
        }
    }
}