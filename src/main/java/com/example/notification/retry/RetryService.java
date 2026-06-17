package com.example.notification.retry;

import com.example.notification.model.DeliveryJob;
import com.example.notification.model.JobStatus;
import com.example.notification.repository.DeliveryJobRepository;
import com.example.notification.worker.DeliveryWorker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * Retry engine with exponential backoff for failed delivery jobs.
 *
 * FROM THE ARTICLE:
 * "When delivery fails, aggressive immediate retries make things worse.
 *  They hammer an already-struggling provider and burn rate limits.
 *  Exponential backoff is the right approach:
 *    1st retry at 30 seconds
 *    2nd retry at 2 minutes
 *    3rd retry at 10 minutes
 *    4th retry at 30 minutes"
 *
 * HOW EXPONENTIAL BACKOFF WORKS:
 * Instead of retrying immediately (which floods a struggling provider),
 * we wait increasing amounts of time between each attempt.
 *
 * Example with provider outage:
 *   Attempt 1: FAILS → wait 30 seconds
 *   Attempt 2: FAILS → wait 2 minutes
 *   Attempt 3: FAILS → wait 10 minutes (provider likely back up by now)
 *   Attempt 4: SUCCESS → done
 *
 * This gives the provider time to recover without overwhelming it.
 *
 * IMPLEMENTATION APPROACH — Scheduled Polling:
 * Every 30 seconds, this service queries the database for FAILED jobs
 * whose wait period has elapsed, and retries them.
 *
 * Why polling instead of a second Kafka queue with delays?
 * - Simpler: no additional Kafka topics needed.
 * - Self-healing: if this service restarts, it picks up from the DB state.
 * - Auditable: the DB shows exactly what was retried and when.
 *
 * Alternative approach for production at scale:
 * Use delayed Kafka topics (Kafka doesn't natively support delays, but
 * libraries like Conduktor or a custom timestamp-based approach can).
 * Or use a separate retry queue in RabbitMQ which natively supports delays.
 *
 * ALSO HANDLES:
 * Stuck PROCESSING jobs — jobs where the worker crashed mid-processing.
 * These would otherwise stay in PROCESSING forever and block monitoring.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class RetryService {

    private final DeliveryJobRepository jobRepository;
    private final DeliveryWorker deliveryWorker;

    /**
     * Retry delay thresholds in milliseconds.
     * Configured in application.properties:
     * notification.retry.delays-ms=30000,120000,600000,1800000
     *
     * Index 0 = delay after attempt 1 (30 seconds)
     * Index 1 = delay after attempt 2 (2 minutes)
     * Index 2 = delay after attempt 3 (10 minutes)
     * Index 3 = delay after attempt 4 (30 minutes)
     */
    @Value("${notification.retry.delays-ms:30000,120000,600000,1800000}")
    private String retryDelaysConfig;

    /**
     * Scheduled retry scan — runs every 30 seconds.
     *
     * WHY 30 SECONDS?
     * The first retry delay is 30 seconds. Scanning every 30 seconds
     * means jobs get their first retry close to the scheduled time.
     * More frequent scanning is wasteful; less frequent adds unnecessary latency.
     *
     * fixedDelay means: wait 30s after the PREVIOUS execution completes.
     * This prevents overlapping scans if the database query is slow.
     */
    @Scheduled(fixedDelay = 30_000)
    public void retryFailedJobs() {
        log.debug("Retry scan started...");

        List<DeliveryJob> failedJobs = jobRepository.findByStatus(JobStatus.FAILED);

        if (failedJobs.isEmpty()) {
            log.debug("No failed jobs to retry.");
            return;
        }

        log.info("Found {} failed jobs to evaluate for retry", failedJobs.size());

        long[] delayThresholds = parseDelays();

        for (DeliveryJob job : failedJobs) {
            if (isReadyToRetry(job, delayThresholds)) {
                log.info("Retrying job {} (attempt {})", job.getId(), job.getRetryCount() + 1);
                try {
                    // Update status to RETRYING before attempting.
                    job.setStatus(JobStatus.RETRYING);
                    job.setUpdatedAt(Instant.now());
                    jobRepository.save(job);

                    // Attempt delivery again through the full pipeline.
                    // DeliveryWorker handles idempotency, rate limiting, and outcome.
                    deliveryWorker.processJob(job);

                } catch (Exception ex) {
                    log.error("Retry attempt for job {} threw exception: {}",
                            job.getId(), ex.getMessage(), ex);
                    // DeliveryWorker already handles status updates internally.
                    // This catch is a safety net for unexpected errors.
                }
            }
        }
    }

    /**
     * Cleanup scan for stuck PROCESSING jobs.
     *
     * If a worker crashes mid-processing, the job stays in PROCESSING status
     * indefinitely. This scan finds jobs stuck in PROCESSING for more than
     * 10 minutes and resets them to FAILED so the retry engine picks them up.
     *
     * Runs every 5 minutes (less frequently than retry scan).
     */
    @Scheduled(fixedDelay = 300_000)
    public void cleanupStuckJobs() {
        // Find PROCESSING jobs last updated more than 10 minutes ago.
        Instant stuckCutoff = Instant.now().minusSeconds(600);

        List<DeliveryJob> stuckJobs = jobRepository
                .findByStatusAndUpdatedAtBefore(JobStatus.PROCESSING, stuckCutoff);

        if (stuckJobs.isEmpty()) {
            return;
        }

        log.warn("Found {} stuck PROCESSING jobs (last updated > 10 min ago). Resetting to FAILED.",
                stuckJobs.size());

        for (DeliveryJob job : stuckJobs) {
            job.setStatus(JobStatus.FAILED);
            job.setFailureReason("Worker crashed mid-processing — auto-reset by cleanup job");
            job.setUpdatedAt(Instant.now());
            jobRepository.save(job);
        }
    }

    // -------------------------------------------------------------------------
    // PRIVATE HELPERS
    // -------------------------------------------------------------------------

    /**
     * Determines if a failed job has waited long enough for its next retry.
     *
     * Uses the job's retry count to look up the appropriate delay threshold.
     * If updatedAt + delay <= now, the job is ready to retry.
     *
     * Example:
     *   retryCount = 1 (first failure), delay threshold = 30 seconds
     *   updatedAt = 10:00:00
     *   now = 10:00:35 → 35 >= 30 → READY
     *   now = 10:00:20 → 20 < 30  → NOT READY
     */
    private boolean isReadyToRetry(DeliveryJob job, long[] delays) {
        int retryIndex = Math.min(job.getRetryCount(), delays.length - 1);
        long requiredDelayMs = delays[retryIndex];

        Instant nextRetryTime = job.getUpdatedAt().plusMillis(requiredDelayMs);
        return Instant.now().isAfter(nextRetryTime);
    }

    /**
     * Parses the comma-separated delay config string into a long array.
     * Example: "30000,120000,600000,1800000" → [30000, 120000, 600000, 1800000]
     */
    private long[] parseDelays() {
        String[] parts = retryDelaysConfig.split(",");
        long[] delays = new long[parts.length];
        for (int i = 0; i < parts.length; i++) {
            delays[i] = Long.parseLong(parts[i].trim());
        }
        return delays;
    }
}
