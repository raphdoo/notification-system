package com.example.notification.worker;

import com.example.notification.model.DeliveryJob;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for the Push notification delivery queue.
 *
 * HIGHER CONCURRENCY FOR PUSH:
 * FCM and APNs both support high concurrency and low latency.
 * Push notifications are expected to be near-real-time, so we allow
 * more parallel threads here.
 *
 * FCM HTTP v1 API supports up to 600 requests/minute per project.
 * APNs supports very high throughput with HTTP/2 multiplexing.
 *
 * PUSH-SPECIFIC NOTE:
 * Invalid device tokens cause "registration-token-not-registered" from FCM.
 * The PushSender handles this by returning DeliveryResult.failure() with that
 * reason. The retry engine will NOT retry an invalid token — it checks the
 * failure reason and moves directly to DEAD_LETTER after 1 attempt.
 * (This optimisation can be added to DeliveryWorker as a future enhancement.)
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class PushWorker {

    private final DeliveryWorker deliveryWorker;

    @KafkaListener(
        topics      = "${notification.topics.push}",
        groupId     = "notification-push-workers",
        concurrency = "5"  // Push providers handle high throughput well
    )
    public void consume(DeliveryJob job, Acknowledgment acknowledgment) {
        log.debug("PushWorker received job {}", job.getId());

        try {
            deliveryWorker.processJob(job);
            acknowledgment.acknowledge();
        } catch (Exception ex) {
            log.error("PushWorker encountered unexpected error on job {}: {}",
                    job.getId(), ex.getMessage(), ex);
        }
    }
}
