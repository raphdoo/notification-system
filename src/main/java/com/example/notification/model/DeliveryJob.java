package com.example.notification.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * A single unit of work in the notification pipeline.
 *
 * RELATIONSHIP TO NotificationEvent:
 * One NotificationEvent fans out into MANY DeliveryJobs.
 *
 * Example:
 *   Event: ORDER_SHIPPED for User 42
 *     |
 *     +---> DeliveryJob (userId=42, channel=EMAIL, status=PENDING)
 *     +---> DeliveryJob (userId=42, channel=PUSH,  status=PENDING)
 *     +---> DeliveryJob (userId=42, channel=SMS,   status=PENDING)
 *
 * WHY PERSIST JOBS?
 * Persisting jobs before publishing them to channel queues means:
 * - If Kafka is temporarily down, jobs are not lost.
 * - We have a complete audit trail of every send attempt.
 * - The retry engine can query FAILED jobs and requeue them.
 * - Monitoring queries work: "how many jobs failed in the last hour?"
 *
 * DESIGN NOTE — JPA Entity:
 * We use @Entity so Hibernate creates the delivery_job table automatically.
 * The @Index annotations speed up the queries the retry engine and
 * monitoring service run most frequently.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(
    name = "delivery_job",
    indexes = {
        // Speeds up: "find all FAILED jobs" (used by retry engine)
        @Index(name = "idx_job_status", columnList = "status"),
        // Speeds up: "find all jobs for event X" (used by idempotency check)
        @Index(name = "idx_job_event_user_channel", columnList = "event_id, user_id, channel")
    }
)
public class DeliveryJob {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /**
     * The original event that spawned this job.
     * Together with userId and channel, forms the idempotency key.
     */
    @Column(name = "event_id", nullable = false)
    private String eventId;

    /**
     * The recipient of this specific notification.
     */
    @Column(name = "user_id", nullable = false)
    private Long userId;

    /**
     * Which delivery channel this job uses.
     * Stored as STRING so database rows are human-readable.
     */
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Channel channel;

    /**
     * Current state in the delivery lifecycle.
     * See JobStatus enum for the full state machine.
     */
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private JobStatus status;

    /**
     * The event type (e.g., "ORDER_SHIPPED").
     * Stored here so workers can select the correct template
     * without needing to re-fetch the original event.
     */
    @Column(name = "event_type", nullable = false)
    private String eventType;

    /**
     * The rendered message ready to send.
     * Populated by the template engine during fanout.
     * Stored so we don't re-render on every retry attempt.
     */
    @Column(name = "rendered_message", columnDefinition = "TEXT")
    private String renderedMessage;

    /**
     * How many delivery attempts have been made.
     * Incremented by the retry engine on each attempt.
     * When this exceeds the configured max, the job moves to DEAD_LETTER.
     */
    @Column(name = "retry_count", nullable = false)
    @Builder.Default
    private int retryCount = 0;

    /**
     * The reason the last attempt failed.
     * Stored for inspection in the DLQ and for alerting.
     * Example: "Provider returned 429 Too Many Requests"
     */
    @Column(name = "failure_reason", columnDefinition = "TEXT")
    private String failureReason;

    /**
     * When this job was created (at fanout time).
     * Used to calculate end-to-end delivery latency.
     */
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /**
     * When the last status update happened.
     * Used for monitoring queries like:
     * "show me all PROCESSING jobs last updated > 10 minutes ago"
     * (those are likely stuck/orphaned jobs)
     */
    @Column(name = "updated_at")
    private Instant updatedAt;

    /**
     * When the notification was successfully delivered.
     * NULL until delivery succeeds.
     * Used to calculate actual delivery latency per channel.
     */
    @Column(name = "delivered_at")
    private Instant deliveredAt;
}
