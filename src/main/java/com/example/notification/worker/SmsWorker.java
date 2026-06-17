package com.example.notification.worker;

import com.example.notification.model.DeliveryJob;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for the SMS delivery queue.
 *
 * LOWER CONCURRENCY THAN EMAIL:
 * concurrency = "2" (vs email's 3) because SMS providers typically have
 * stricter per-second rate limits than email providers.
 * Adjust this based on your provider's throughput limits:
 * - Twilio US long code: 1 message/second
 * - Twilio short code: 100 messages/second
 * - Termii: depends on plan
 *
 * SEPARATE GROUP ID:
 * "notification-sms-workers" is a different consumer group from email.
 * Each consumer group maintains its own offset position in the topic.
 * This ensures SMS and email workers advance independently.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class SmsWorker {

    private final DeliveryWorker deliveryWorker;

    @KafkaListener(
        topics      = "${notification.topics.sms}",
        groupId     = "notification-sms-workers",
        concurrency = "2"  // Lower than email due to SMS carrier rate limits
    )
    public void consume(DeliveryJob job, Acknowledgment acknowledgment) {
        log.debug("SmsWorker received job {}", job.getId());

        try {
            deliveryWorker.processJob(job);
            acknowledgment.acknowledge();
        } catch (Exception ex) {
            log.error("SmsWorker encountered unexpected error on job {}: {}",
                    job.getId(), ex.getMessage(), ex);
            // No ack = Kafka retries.
        }
    }
}
