package com.allure.pipeline.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Simple sliding-window rate limiter.
 * Tracks timestamps of recent requests and sleeps when the window is full.
 *
 * ERP limit: 60 req/min. We use a configurable max (default 55) as a safety buffer.
 */
public class RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);
    private static final long WINDOW_MS = 60_000L; // 1 minute

    private final int maxPerWindow;
    private final Deque<Long> timestamps = new ArrayDeque<>();

    public RateLimiter(int maxPerWindow) {
        this.maxPerWindow = maxPerWindow;
    }

    /**
     * Blocks until a request slot is available within the rate limit window.
     */
    public synchronized void acquire() {
        long now = System.currentTimeMillis();
        // Remove timestamps older than the window
        while (!timestamps.isEmpty() && now - timestamps.peekFirst() > WINDOW_MS) {
            timestamps.pollFirst();
        }
        if (timestamps.size() >= maxPerWindow) {
            long oldest = timestamps.peekFirst();
            long waitMs = WINDOW_MS - (now - oldest) + 100; // +100ms buffer
            if (waitMs > 0) {
                log.info("Rate limit window full ({}/{} req). Waiting {}ms...", timestamps.size(), maxPerWindow, waitMs);
                try { Thread.sleep(waitMs); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
        }
        timestamps.addLast(System.currentTimeMillis());
    }

    /**
     * Called on HTTP 429 — back off for 60 seconds.
     */
    public void backOffOnRateLimit() {
        log.warn("Received 429 from ERP. Backing off 60 seconds...");
        try { Thread.sleep(60_000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
