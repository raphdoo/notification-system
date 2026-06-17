package com.example.notification.metrics;

import com.example.notification.model.Channel;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Centralised metrics for the notification pipeline.
 *
 * FROM THE ARTICLE:
 * "A notification system that isn't monitored is a system that fails silently."
 * "Track: Delivery rate, Failure rate, End-to-end latency, Bounce rate, DLQ depth."
 *
 * HOW IT WORKS:
 * Micrometer records metrics in-memory and exposes them via:
 *   GET /actuator/prometheus
 *
 * A Prometheus instance scrapes that endpoint periodically.
 * Grafana reads Prometheus and shows dashboards.
 *
 * METRIC NAMING CONVENTION:
 * notification.{channel}.{outcome}
 * Example: notification.email.delivered, notification.sms.failed
 *
 * Tags allow us to slice metrics by channel, event type, etc.
 * in Grafana without needing separate metrics for each combination.
 *
 * PRODUCTION ALERT THRESHOLDS (examples):
 * - Alert if notification.email.failed rate > 5% over 5 minutes.
 * - Alert if notification.dlq.total increases by > 100 in 10 minutes.
 * - Alert if notification.*.latency_seconds p99 > 30 seconds.
 */
@Component
@Slf4j
public class NotificationMetrics {

    private final MeterRegistry registry;

    // Counters for delivery outcomes per channel.
    // We create these lazily using registry.counter() with tags.

    public NotificationMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    /**
     * Records a successful delivery.
     * Increments: notification.delivered (channel=EMAIL|SMS|PUSH|IN_APP)
     */
    public void recordDelivered(Channel channel) {
        Counter.builder("notification.delivered")
                .description("Total notifications successfully delivered")
                .tag("channel", channel.name())
                .register(registry)
                .increment();

        log.debug("Metric recorded: delivered via {}", channel);
    }

    /**
     * Records a failed delivery attempt.
     * Increments: notification.failed (channel=EMAIL|SMS|PUSH|IN_APP)
     *
     * Alert rule: if this rises sharply, a channel provider is probably down.
     */
    public void recordFailed(Channel channel) {
        Counter.builder("notification.failed")
                .description("Total failed notification delivery attempts")
                .tag("channel", channel.name())
                .register(registry)
                .increment();
    }

    /**
     * Records a job moved to the Dead Letter Queue.
     * Increments: notification.dlq.total
     *
     * CRITICAL ALERT: DLQ growth means notifications are being permanently dropped.
     * Alert on: notification.dlq.total rate > 0 sustained for > 5 minutes.
     */
    public void recordDeadLetter(Channel channel) {
        Counter.builder("notification.dlq.total")
                .description("Total notifications sent to dead letter queue")
                .tag("channel", channel.name())
                .register(registry)
                .increment();

        log.warn("DLQ metric recorded for channel {} — investigate provider issues", channel);
    }

    /**
     * Records a rate-limited delivery (user hit their quota).
     * Useful to detect: "are we being too aggressive with notifications?"
     */
    public void recordRateLimited(Channel channel) {
        Counter.builder("notification.rate_limited")
                .description("Notifications suppressed by rate limiter")
                .tag("channel", channel.name())
                .register(registry)
                .increment();
    }

    /**
     * Records a duplicate detected (idempotency protection triggered).
     * Useful to measure: "how often does Kafka redeliver the same event?"
     * High counts here indicate Kafka consumer group rebalancing issues.
     */
    public void recordDuplicate(Channel channel) {
        Counter.builder("notification.duplicate")
                .description("Duplicate notifications prevented by idempotency check")
                .tag("channel", channel.name())
                .register(registry)
                .increment();
    }

    /**
     * Records end-to-end delivery latency.
     *
     * @param channel   The delivery channel.
     * @param createdAt When the original event was created.
     *
     * This measures: "how long from the business event happening
     * to the notification reaching the provider?"
     * Target: < 5 seconds for push/SMS, < 60 seconds for email.
     */
    public void recordDeliveryLatency(Channel channel, Instant createdAt) {
        long latencyMs = Duration.between(createdAt, Instant.now()).toMillis();

        Timer.builder("notification.delivery.latency")
                .description("End-to-end notification delivery latency in milliseconds")
                .tag("channel", channel.name())
                .register(registry)
                .record(Duration.ofMillis(latencyMs));

        log.debug("Delivery latency for {} channel: {}ms", channel, latencyMs);
    }

    /**
     * Records the fanout size (how many jobs were created from one event).
     * Useful for capacity planning and detecting fanout storms.
     */
    public void recordFanoutSize(int recipientCount) {
        registry.summary("notification.fanout.size",
                "description", "Number of recipients per fanout event")
                .record(recipientCount);
    }
}
