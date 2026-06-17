package com.example.notification.worker;

import com.example.notification.model.DeliveryJob;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for the in-app notification delivery queue.
 *
 * IN-APP IS THE FASTEST CHANNEL:
 * In-app delivery is a local database write (no external provider call).
 * It is the most reliable channel (no provider rate limits, no external dependency).
 * We allow higher concurrency here because the bottleneck is only the database.
 *
 * CONCURRENCY vs. DATABASE CONNECTIONS:
 * Each thread holds a database connection during the transaction.
 * Don't set concurrency higher than your connection pool size.
 * Default HikariCP pool size is 10. With 4 threads for in-app,
 * we leave headroom for other database operations.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InAppWorker {

    private final DeliveryWorker deliveryWorker;

    @KafkaListener(
        topics      = "${notification.topics.inapp}",
        groupId     = "notification-inapp-workers",
        concurrency = "4"
    )
    public void consume(DeliveryJob job, Acknowledgment acknowledgment) {
        log.debug("InAppWorker received job {}", job.getId());

        try {
            deliveryWorker.processJob(job);
            acknowledgment.acknowledge();
        } catch (Exception ex) {
            log.error("InAppWorker encountered unexpected error on job {}: {}",
                    job.getId(), ex.getMessage(), ex);
        }
    }
}
