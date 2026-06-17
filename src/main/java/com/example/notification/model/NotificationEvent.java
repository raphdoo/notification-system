package com.example.notification.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;

/**
 * Represents a business event published by an upstream service.
 *
 * DESIGN PRINCIPLE:
 * This is a thin envelope. It carries "what happened" — it does NOT
 * carry the final message text. That is the template engine's job.
 *
 * EXAMPLE EVENTS:
 *   - eventType = "ORDER_SHIPPED", userId = 42, payload = {orderId: "ORD-99"}
 *   - eventType = "NEW_POST",      userId = 7,  payload = {postId: "POST-55"}
 *   - eventType = "PRICE_ALERT",   userId = 10, payload = {symbol: "AAPL", price: "183.50"}
 *
 * WHY eventId EXISTS:
 * Kafka guarantees at-least-once delivery. The same event CAN arrive more
 * than once (e.g., after a consumer crash and restart). The eventId, combined
 * with (userId, channel), forms the idempotency key that prevents duplicate
 * notifications. See SentNotificationRepository for the constraint.
 *
 * SERIALIZATION:
 * @JsonIgnoreProperties(ignoreUnknown = true) means if an upstream service
 * adds a new field to the event, our service won't crash — it just ignores
 * the unknown field. This makes the consumer tolerant of schema evolution.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class NotificationEvent implements Serializable {

    /**
     * Globally unique identifier for this event.
     * Upstream service must generate this (e.g., UUID.randomUUID()).
     * This is the foundation of the idempotency system.
     */
    private String eventId;

    /**
     * Identifies the type of business event.
     * Used by the fanout engine to:
     * 1. Determine recipient list (who should receive this).
     * 2. Select the correct template per channel.
     * Examples: "ORDER_SHIPPED", "NEW_FOLLOWER", "PRICE_ALERT"
     */
    private String eventType;

    /**
     * The user who caused the event (the actor).
     * For ORDER_SHIPPED: the customer who placed the order.
     * For NEW_POST: the author of the post (recipients are their followers).
     */
    private Long userId;

    /**
     * Arbitrary key-value data specific to this event type.
     * The template engine uses these values for variable interpolation.
     * Example: {"orderId": "ORD-99", "carrier": "FedEx", "trackingUrl": "..."}
     */
    private Map<String, String> payload;

    /**
     * When the event was created by the upstream service.
     * Used for:
     * - Audit logging
     * - Detecting stale events (e.g., ignore events older than 24h)
     * - Calculating end-to-end delivery latency (now - createdAt)
     */
    private Instant createdAt;
}
