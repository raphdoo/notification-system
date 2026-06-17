package com.example.notification.worker;

import com.example.notification.delivery.DeliveryResult;
import com.example.notification.delivery.SenderRegistry;
import com.example.notification.metrics.NotificationMetrics;
import com.example.notification.model.DeliveryJob;
import com.example.notification.model.JobStatus;
import com.example.notification.model.SentNotification;
import com.example.notification.ratelimit.TokenBucketRateLimiter;
import com.example.notification.repository.DeliveryJobRepository;
import com.example.notification.repository.SentNotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Core delivery logic shared by all channel-specific workers.
 *
 * EVERY DELIVERY ATTEMPT FOLLOWS THIS SEQUENCE:
 *
 *   1. IDEMPOTENCY CHECK
 *      Has this (eventId, userId, channel) already been delivered?
 *      → If YES: skip, log, record duplicate metric. Done.
 *      → If NO: proceed.
 *
 *   2. RATE LIMIT CHECK
 *      Has this user hit their notification quota for this channel?
 *      → If OVER LIMIT: mark FAILED with reason, record metric. Done.
 *      → If UNDER LIMIT: proceed.
 *
 *   3. MARK AS PROCESSING
 *      Update job status to PROCESSING and save.
 *      Why? If we crash here, the job is in PROCESSING state,
 *      which a cleanup job can detect and reset to FAILED.
 *
 *   4. SEND
 *      Call the channel sender (EmailSender, SmsSender, etc.)
 *      Get back a DeliveryResult (success or failure with reason).
 *
 *   5. HANDLE RESULT
 *      On SUCCESS:
 *        - Mark job DELIVERED, save delivered_at timestamp.
 *        - Write idempotency record to sent_notifications.
 *        - Record delivery + latency metrics.
 *      On FAILURE:
 *        - Increment retry_count.
 *        - If under max retries: mark FAILED (retry engine picks up later).
 *        - If over max retries: mark DEAD_LETTER, record DLQ metric.
 *
 * @Transactional on processJob ensures the status update and idempotency
 * record are written atomically. If either fails, both roll back.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class DeliveryWorker {

    private final SenderRegistry senderRegistry;
    private final DeliveryJobRepository jobRepository;
    private final SentNotificationRepository sentNotificationRepository;
    private final TokenBucketRateLimiter rateLimiter;
    private final NotificationMetrics metrics;

    @Value("${notification.retry.max-attempts:4}")
    private int maxRetryAttempts;

    /**
     * Processes a single delivery job through the full pipeline:
     * idempotency → rate limit → send → record outcome.
     *
     * Called by channel-specific Kafka consumers (EmailWorker, SmsWorker, etc.)
     *
     * @param job The delivery job consumed from a channel queue.
     */
    @Transactional
    public void processJob(DeliveryJob job) {
        log.info("Processing delivery job {} — user={}, channel={}, event={}",
                job.getId(), job.getUserId(), job.getChannel(), job.getEventId());

        // ====================================================================
        // STEP 1: IDEMPOTENCY CHECK
        // Before doing anything, check if this notification was already sent.
        // This protects against Kafka redelivery and accidental double-publishes.
        // ====================================================================
        boolean alreadySent = sentNotificationRepository
                .existsByEventIdAndUserIdAndChannel(
                        job.getEventId(),
                        job.getUserId(),
                        job.getChannel()
                );

        if (alreadySent) {
            log.info("Duplicate detected — job {} already delivered. Skipping.",
                    job.getId());
            metrics.recordDuplicate(job.getChannel());
            // Mark this job as delivered (it was, just not by us this time).
            markDelivered(job);
            return;
        }

        // ====================================================================
        // STEP 2: RATE LIMIT CHECK
        // Check per-user, per-channel quota before sending.
        // ====================================================================
        boolean allowed = rateLimiter.tryConsume(
                job.getUserId(),
                job.getChannel().name()
        );

        if (!allowed) {
            log.warn("Rate limit exceeded for user {} on channel {}. Job {} suppressed.",
                    job.getUserId(), job.getChannel(), job.getId());
            metrics.recordRateLimited(job.getChannel());
            // Treat as a retryable failure — the rate limit window resets in 1 minute.
            handleFailure(job, "Rate limit exceeded — will retry after rate limit resets");
            return;
        }

        // ====================================================================
        // STEP 3: MARK AS PROCESSING
        // Record that a worker has picked this up.
        // If the JVM crashes after this point, the job stays in PROCESSING.
        // A cleanup job (see RetryService) resets stuck PROCESSING jobs.
        // ====================================================================
        job.setStatus(JobStatus.PROCESSING);
        job.setUpdatedAt(Instant.now());
        jobRepository.save(job);

        // ====================================================================
        // STEP 4: SEND
        // Delegate to the appropriate channel sender.
        // The sender catches its own exceptions and returns a DeliveryResult.
        // ====================================================================
        DeliveryResult result = senderRegistry
                .getSender(job.getChannel())
                .send(job);

        // ====================================================================
        // STEP 5: HANDLE RESULT
        // ====================================================================
        if (result.isSuccess()) {
            handleSuccess(job);
        } else {
            handleFailure(job, result.getFailureReason());
        }
    }

    // -------------------------------------------------------------------------
    // PRIVATE HELPERS
    // -------------------------------------------------------------------------

    /**
     * Handles a successful delivery:
     * 1. Marks the job as DELIVERED.
     * 2. Writes the idempotency record (prevents future duplicates).
     * 3. Records metrics.
     */
    private void handleSuccess(DeliveryJob job) {
        // Update job status.
        job.setStatus(JobStatus.DELIVERED);
        job.setDeliveredAt(Instant.now());
        job.setUpdatedAt(Instant.now());
        jobRepository.save(job);

        // Write idempotency record.
        // If this INSERT fails due to the unique constraint (race condition
        // with another worker), we catch it and treat it as "already sent" —
        // which is fine, because the notification WAS sent.
        try {
            SentNotification record = SentNotification.builder()
                    .eventId(job.getEventId())
                    .userId(job.getUserId())
                    .channel(job.getChannel())
                    .sentAt(Instant.now())
                    .build();
            sentNotificationRepository.save(record);
        } catch (DataIntegrityViolationException ex) {
            // Unique constraint violation = another worker already wrote this record.
            // This is normal in at-least-once delivery scenarios. Just log it.
            log.debug("Idempotency record already exists for job {} — " +
                    "concurrent duplicate worker. This is safe.", job.getId());
        }

        // Record metrics.
        metrics.recordDelivered(job.getChannel());
        metrics.recordDeliveryLatency(job.getChannel(), job.getCreatedAt());

        log.info("Job {} DELIVERED via {} for user {}",
                job.getId(), job.getChannel(), job.getUserId());
    }

    /**
     * Handles a delivery failure:
     * - If under max retries: mark FAILED (retry engine requeues with delay).
     * - If at/over max retries: mark DEAD_LETTER (needs human inspection).
     */
    private void handleFailure(DeliveryJob job, String reason) {
        int newRetryCount = job.getRetryCount() + 1;
        job.setRetryCount(newRetryCount);
        job.setFailureReason(reason);
        job.setUpdatedAt(Instant.now());

        if (newRetryCount >= maxRetryAttempts) {
            // Maximum retries exceeded — send to dead letter queue.
            job.setStatus(JobStatus.DEAD_LETTER);
            metrics.recordDeadLetter(job.getChannel());
            log.error("Job {} moved to DEAD_LETTER after {} attempts. Reason: {}",
                    job.getId(), newRetryCount, reason);
        } else {
            // Still under retry limit — mark as FAILED for retry engine.
            job.setStatus(JobStatus.FAILED);
            metrics.recordFailed(job.getChannel());
            log.warn("Job {} FAILED (attempt {}/{}). Will retry. Reason: {}",
                    job.getId(), newRetryCount, maxRetryAttempts, reason);
        }

        jobRepository.save(job);
    }

    /**
     * Marks a job as delivered without writing an idempotency record.
     * Used when the idempotency check confirms it was already sent.
     */
    private void markDelivered(DeliveryJob job) {
        job.setStatus(JobStatus.DELIVERED);
        job.setUpdatedAt(Instant.now());
        jobRepository.save(job);
    }
}
