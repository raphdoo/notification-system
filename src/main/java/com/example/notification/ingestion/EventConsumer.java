package com.example.notification.ingestion;

import com.example.notification.model.NotificationEvent;
import com.example.notification.service.FanoutService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

/**
 * Event Ingestion Layer — the entry point of the notification pipeline.
 *
 * FROM THE ARTICLE:
 * "Calling the notification service directly over HTTP from upstream services
 *  is the first architectural mistake. If the notification service is down or
 *  slow, the calling service becomes unavailable or blocks."
 *
 * THIS CLASS DOES ONE THING:
 * Receive business events from Kafka and hand them to the fanout engine.
 * Nothing else.
 *
 * It does NOT:
 * - Send emails.
 * - Check user preferences.
 * - Render messages.
 * - Retry anything.
 *
 * This clean separation means you can change the fanout logic without
 * ever touching the Kafka consumer, and vice versa.
 *
 * THE RELIABILITY CONTRACT:
 *
 * SUCCESS PATH:
 *   Kafka delivers event
 *   → FanoutService creates all delivery jobs (transactional DB write)
 *   → We acknowledge the offset
 *   → Kafka marks this message as consumed
 *
 * FAILURE PATH:
 *   Kafka delivers event
 *   → FanoutService throws an exception (DB down, OOM, etc.)
 *   → We do NOT acknowledge
 *   → Kafka redelivers the same event after a delay
 *   → Idempotency constraints on DeliveryJob prevent duplicate jobs
 *     (the unique constraint would prevent re-creating jobs that already exist)
 *
 * This gives us guaranteed at-least-once processing of every event.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class EventConsumer {

    private final FanoutService fanoutService;

    /**
     * Consumes a NotificationEvent from the inbound topic.
     *
     * groupId = "notification-fanout" — a dedicated consumer group for the
     * fanout step, separate from the delivery worker groups. This allows
     * independent scaling of ingestion vs. delivery.
     *
     * concurrency = "2" — two threads can run fanout in parallel.
     * Only increase this if the inbound topic has more than 2 partitions
     * AND fanout throughput is a bottleneck.
     */
    @KafkaListener(
        topics      = "${notification.topics.inbound}",
        groupId     = "notification-fanout",
        concurrency = "2"
    )
    public void consume(NotificationEvent event, Acknowledgment acknowledgment) {
        log.info("Received event: id={}, type={}, userId={}",
                event.getEventId(), event.getEventType(), event.getUserId());

        try {
            // Hand off to fanout engine.
            // This call is transactional — either all delivery jobs are created,
            // or none are (if the DB transaction rolls back).
            fanoutService.processEvent(event);

            // Acknowledge ONLY after all jobs are safely persisted.
            // This is the critical ordering: persist first, then ack.
            acknowledgment.acknowledge();

            log.info("Event {} processed and acknowledged", event.getEventId());

        } catch (Exception ex) {
            // Do NOT acknowledge on failure.
            // Kafka will redeliver after the configured retry interval.
            //
            // Common failure causes:
            // - Database temporarily unavailable (transient — will auto-recover)
            // - Fanout logic bug (persistent — needs code fix + redeploy)
            //
            // In production, add a circuit breaker here: if failure rate is high,
            // pause the consumer to give the downstream system time to recover.
            log.error("Failed to process event {}. Will redeliver. Error: {}",
                    event.getEventId(), ex.getMessage(), ex);
        }
    }
}
