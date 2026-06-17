package com.example.notification.worker;

import com.example.notification.model.DeliveryJob;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for the email delivery queue.
 *
 * ISOLATION PRINCIPLE:
 * This worker ONLY processes jobs from the "email-delivery" topic.
 * If SendGrid is down and thousands of email jobs back up, SMS and Push
 * workers continue processing their own queues without interference.
 *
 * CONCURRENCY:
 * concurrency = "3" means Spring creates 3 consumer threads for this listener.
 * So up to 3 email jobs can be processed in parallel.
 * Tune this based on:
 * - How many email API calls your provider allows per second.
 * - How many partitions the email-delivery topic has.
 *   (concurrency should not exceed partition count — extra threads idle)
 *
 * MANUAL ACKNOWLEDGMENT:
 * We use AckMode.MANUAL to only commit the Kafka offset AFTER the job
 * has been fully processed (success or failure recorded in DB).
 *
 * If we used auto-commit and the JVM crashed between receiving the message
 * and saving the result, the job would be silently lost.
 *
 * With manual ack:
 * - JVM crash before ack → Kafka redelivers the message → idempotency check
 *   in DeliveryWorker prevents duplicate sending → safe.
 * - Successful processing → ack → Kafka marks it consumed → correct.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class EmailWorker {

    private final DeliveryWorker deliveryWorker;

    /**
     * Consumes a delivery job from the email queue and processes it.
     *
     * @param job            The delivery job deserialized from Kafka.
     * @param acknowledgment Kafka acknowledgment handle — we call this
     *                       ONLY after the job is processed.
     */
    @KafkaListener(
        topics     = "${notification.topics.email}",
        groupId    = "notification-email-workers",
        concurrency = "3"  // 3 parallel threads for email delivery
    )
    public void consume(DeliveryJob job, Acknowledgment acknowledgment) {
        log.debug("EmailWorker received job {}", job.getId());

        try {
            // Delegate all delivery logic to the shared DeliveryWorker.
            // All channels go through the same pipeline:
            // idempotency → rate limit → send → record outcome.
            deliveryWorker.processJob(job);

            // Only acknowledge AFTER the job is fully processed.
            // This tells Kafka: "I'm done with this message."
            acknowledgment.acknowledge();

        } catch (Exception ex) {
            // Unexpected exception from DeliveryWorker itself (not from the sender —
            // senders catch their own exceptions).
            // Do NOT acknowledge — Kafka will redeliver the message.
            // The idempotency check in DeliveryWorker prevents double-sending.
            log.error("EmailWorker encountered unexpected error on job {}: {}",
                    job.getId(), ex.getMessage(), ex);
            // No acknowledgment here = Kafka retries delivery.
        }
    }
}
