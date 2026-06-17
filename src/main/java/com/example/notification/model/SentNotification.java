package com.example.notification.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Idempotency log — the deduplication table.
 *
 * DESIGN PRINCIPLE FROM THE ARTICLE:
 * "Message queues guarantee at-least-once delivery. That means the same
 *  event can be processed more than once. Without idempotency, users receive
 *  duplicate push notifications and duplicate emails."
 *
 * HOW IT WORKS:
 * Before dispatching any notification, the delivery worker checks this table:
 *
 *   SELECT * FROM sent_notification
 *   WHERE event_id = ? AND user_id = ? AND channel = ?
 *
 * If a row exists → the notification was already sent → SKIP, do nothing.
 * If no row exists → send the notification → INSERT a row.
 *
 * The UNIQUE CONSTRAINT on (event_id, user_id, channel) is the safety net.
 * Even if two workers race and both pass the SELECT check simultaneously,
 * only one INSERT will succeed. The other gets a constraint violation,
 * which the worker catches and treats as "already sent".
 *
 * WHAT THE IDEMPOTENCY KEY MEANS:
 * event_id = "ORD-SHIP-123"
 * user_id  = 42
 * channel  = EMAIL
 *
 * This means: "user 42 was notified about event ORD-SHIP-123 via email".
 * No matter how many times Kafka delivers this event, only one email goes out.
 *
 * PERFORMANCE NOTE:
 * This table grows over time. Archive or purge rows older than 30-90 days.
 * The lookup only needs eventId + userId + channel, so the query stays fast.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(
    name = "sent_notification",
    uniqueConstraints = {
        // THE core idempotency constraint.
        // This is what prevents duplicate notifications.
        @UniqueConstraint(
            name = "uq_sent_event_user_channel",
            columnNames = {"event_id", "user_id", "channel"}
        )
    },
    indexes = {
        // Speeds up the idempotency lookup before every send.
        @Index(name = "idx_sent_event_user_channel",
               columnList = "event_id, user_id, channel")
    }
)
public class SentNotification {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false)
    private String eventId;

    @Column(name = "user_id", nullable = false)
    private Long userId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Channel channel;

    /**
     * When the notification was successfully dispatched.
     * Useful for audits: "prove that this user was notified on this date."
     */
    @Column(name = "sent_at", nullable = false)
    private Instant sentAt;
}
