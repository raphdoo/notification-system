package com.example.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Production-grade Notification Service
 *
 * ============================================================
 * SYSTEM OVERVIEW
 * ============================================================
 *
 * This service implements the full notification pipeline described
 * in the article "How to design a notification system that doesn't
 * fall apart at scale."
 *
 * ARCHITECTURE (3 layers):
 *
 *  Layer 1 — EVENT INGESTION
 *  ┌─────────────────────────────────────────────────────────┐
 *  │  Upstream services (Order, Social, Finance, etc.)       │
 *  │       │                                                  │
 *  │       ▼  publish to Kafka                               │
 *  │  [notifications topic]                                  │
 *  │       │                                                  │
 *  │       ▼                                                  │
 *  │  EventConsumer.java ← receives business events          │
 *  └─────────────────────────────────────────────────────────┘
 *
 *  Layer 2 — FANOUT ENGINE
 *  ┌─────────────────────────────────────────────────────────┐
 *  │  FanoutService.java                                     │
 *  │   1. Resolve recipients (RecipientResolver)             │
 *  │   2. Check preferences (UserPreferenceService)          │
 *  │   3. Render messages (TemplateService)                  │
 *  │   4. Create delivery jobs (DeliveryJob entities)        │
 *  │   5. Publish to channel-specific queues                 │
 *  │                                                         │
 *  │  [email-delivery] [sms-delivery] [push-delivery] [inapp]│
 *  └─────────────────────────────────────────────────────────┘
 *
 *  Layer 3 — DELIVERY WORKERS
 *  ┌─────────────────────────────────────────────────────────┐
 *  │  EmailWorker → SmsSender/EmailSender/PushSender         │
 *  │  SmsWorker   → (idempotency + rate limit + send)        │
 *  │  PushWorker  → DeliveryWorker (shared core logic)       │
 *  │  InAppWorker → SenderRegistry (strategy pattern)        │
 *  └─────────────────────────────────────────────────────────┘
 *
 * RELIABILITY FEATURES:
 *  ✅ Idempotency (SentNotification table prevents duplicates)
 *  ✅ Retry with exponential backoff (RetryService)
 *  ✅ Dead Letter Queue for permanently failed jobs
 *  ✅ Manual Kafka offset commit (no silent message loss)
 *  ✅ Rate limiting per user per channel (TokenBucketRateLimiter)
 *  ✅ User preference enforcement (UserPreferenceService)
 *  ✅ Template engine with variable interpolation (TemplateService)
 *  ✅ Channel isolation (separate Kafka topics per channel)
 *  ✅ Metrics and monitoring (NotificationMetrics + Actuator)
 *  ✅ Stuck job cleanup (RetryService.cleanupStuckJobs)
 *
 * QUICK START:
 *  1. Start Kafka: docker run -p 9092:9092 apache/kafka:latest
 *  2. Run this service: mvn spring-boot:run
 *  3. H2 console:       http://localhost:8080/h2-console
 *  4. Trigger a test:   POST http://localhost:8080/api/notifications/trigger
 *     Body: {"eventType": "ORDER_SHIPPED", "userId": 1,
 *            "payload": {"orderId":"ORD-99","carrier":"FedEx",
 *                        "trackingUrl":"https://track.fedex.com/99",
 *                        "userName":"Alice"}}
 *  5. Check results:    GET  http://localhost:8080/api/notifications/jobs/{eventId}
 *  6. View stats:       GET  http://localhost:8080/api/notifications/stats
 *  7. Metrics:          GET  http://localhost:8080/actuator/prometheus
 */
@SpringBootApplication
public class NotificationApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationApplication.class, args);
    }
}
