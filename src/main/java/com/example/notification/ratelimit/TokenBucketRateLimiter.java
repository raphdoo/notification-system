package com.example.notification.ratelimit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Token Bucket Rate Limiter for per-user, per-channel notification throttling.
 *
 * THE PROBLEM IT SOLVES (from the article):
 * "Per-user rate limiting prevents a flood of notifications reaching the same
 *  user in a short window. A user who gets five notifications in ten minutes
 *  from the same app will mute or uninstall it."
 *
 * HOW THE TOKEN BUCKET ALGORITHM WORKS:
 *
 *   Imagine each user has a "bucket" with a maximum capacity of N tokens.
 *
 *   - Each minute, tokens refill up to the maximum.
 *   - Each notification attempt consumes 1 token.
 *   - If the bucket is empty (0 tokens), the notification is rejected.
 *
 *   Example (max=5 per minute):
 *     Time 0:00 → Bucket: 5 tokens
 *     Send 3 notifications → Bucket: 2 tokens
 *     Send 2 more → Bucket: 0 tokens
 *     Send 1 more → REJECTED (bucket empty)
 *     Time 1:00 → Bucket refills to 5 tokens
 *
 * WHY TOKEN BUCKET OVER FIXED WINDOW?
 * Fixed window counters allow burst attacks at window boundaries.
 * Token bucket is smoother and handles bursts more gracefully.
 *
 * STORAGE:
 * Uses ConcurrentHashMap (in-memory). For a distributed deployment
 * (multiple service instances), replace with Redis so all instances
 * share the same rate limit state.
 *
 * PRODUCTION UPGRADE PATH:
 * Replace ConcurrentHashMap with Redis INCR + EXPIRE commands.
 * The interface stays the same, only the storage layer changes.
 */
@Component
@Slf4j
public class TokenBucketRateLimiter {

    /**
     * Maximum notifications per user per minute (per channel).
     * Configured in application.properties.
     */
    @Value("${notification.ratelimit.max-per-minute:5}")
    private int maxPerMinute;

    /**
     * Key structure: "userId:channel" → token bucket state.
     * Using ConcurrentHashMap for thread-safe access from parallel workers.
     */
    private final ConcurrentHashMap<String, TokenBucket> buckets =
            new ConcurrentHashMap<>();

    /**
     * Attempts to consume one token for the given (userId, channel) pair.
     *
     * @param userId  The recipient user
     * @param channel The delivery channel (e.g., "EMAIL", "SMS")
     * @return true if a token was consumed (notification is allowed),
     *         false if the bucket is empty (notification should be suppressed)
     */
    public boolean tryConsume(Long userId, String channel) {
        String key = userId + ":" + channel;

        // Get or create the bucket for this user+channel combination.
        TokenBucket bucket = buckets.computeIfAbsent(
                key,
                k -> new TokenBucket(maxPerMinute)
        );

        boolean allowed = bucket.tryConsume();

        if (!allowed) {
            log.debug("Rate limit exceeded for user {} on channel {}. " +
                    "Notification suppressed.", userId, channel);
        }

        return allowed;
    }

    // -------------------------------------------------------------------------
    // INNER CLASS: TokenBucket
    // Encapsulates the state of one user+channel's rate limit bucket.
    // -------------------------------------------------------------------------

    /**
     * Thread-safe token bucket for a single (user, channel) rate limit.
     */
    private static class TokenBucket {

        private final int maxTokens;
        private int availableTokens;
        private long lastRefillTime;       // Epoch seconds

        TokenBucket(int maxTokens) {
            this.maxTokens = maxTokens;
            this.availableTokens = maxTokens;   // Start full
            this.lastRefillTime = Instant.now().getEpochSecond();
        }

        /**
         * Attempts to consume one token.
         * Refills the bucket first if a minute has elapsed since last refill.
         *
         * synchronized ensures thread safety — multiple Kafka consumer threads
         * can call this concurrently for the same user.
         */
        synchronized boolean tryConsume() {
            refillIfNeeded();

            if (availableTokens > 0) {
                availableTokens--;
                return true;
            }

            return false;
        }

        /**
         * Refills the bucket to max if one minute has elapsed.
         * Called at the start of every tryConsume().
         */
        private void refillIfNeeded() {
            long now = Instant.now().getEpochSecond();
            long secondsElapsed = now - lastRefillTime;

            // Refill once per 60-second window.
            if (secondsElapsed >= 60) {
                availableTokens = maxTokens;
                lastRefillTime = now;
                // Integer division: handles the case where multiple minutes
                // elapsed between checks (e.g., during a long quiet period).
            }
        }
    }
}
