package com.example.notification.repository;

import com.example.notification.model.Channel;
import com.example.notification.model.DeliveryJob;
import com.example.notification.model.JobStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;

/**
 * Data access layer for DeliveryJob entities.
 *
 * Spring Data JPA generates the SQL queries from the method names automatically.
 * No need to write JPQL or native SQL for these standard operations.
 */
@Repository
public interface DeliveryJobRepository extends JpaRepository<DeliveryJob, Long> {

    /**
     * Finds all jobs in a given status — used by:
     * - Retry engine: findByStatus(FAILED) to requeue failed jobs.
     * - Monitoring: findByStatus(DEAD_LETTER) to alert on DLQ growth.
     * - Dashboard: count delivered vs failed in a time window.
     */
    List<DeliveryJob> findByStatus(JobStatus status);

    /**
     * Finds failed jobs for a specific channel.
     * Used by the retry engine to process each channel's failures
     * independently (different retry intervals per channel).
     */
    List<DeliveryJob> findByStatusAndChannel(JobStatus status, Channel channel);

    /**
     * Finds all jobs for a given event — used during manual investigation
     * of a failed event to see which channels succeeded and which failed.
     */
    List<DeliveryJob> findByEventId(String eventId);

    /**
     * Used by monitoring to count jobs by status.
     * Feeds the metrics dashboard: "X emails delivered, Y failed".
     */
    long countByStatus(JobStatus status);

    /**
     * Used by monitoring to count failures per channel.
     * Helps identify if one specific channel is having problems.
     */
    long countByStatusAndChannel(JobStatus status, Channel channel);

    /**
     * Finds PROCESSING jobs that have not been updated recently.
     * These are likely orphaned jobs where the worker crashed mid-processing.
     * A scheduled cleanup job can reset these to FAILED so they get retried.
     * Example: find jobs stuck in PROCESSING for more than 10 minutes.
     */
    List<DeliveryJob> findByStatusAndUpdatedAtBefore(JobStatus status, Instant cutoff);
}
