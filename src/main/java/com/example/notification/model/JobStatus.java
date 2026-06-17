package com.example.notification.model;

/**
 * The lifecycle of a single delivery job.
 *
 * Every job moves through these states in order.
 * Understanding the flow is essential for debugging and monitoring.
 *
 * Flow diagram:
 *
 *   PENDING
 *     |
 *     v
 *   PROCESSING  <-- worker picked it up
 *     |
 *     +--------> DELIVERED  <-- provider accepted it (success)
 *     |
 *     +--------> FAILED     <-- provider rejected it
 *                  |
 *                  v
 *               RETRYING    <-- back in queue with a delay
 *                  |
 *                  | (after max retries exceeded)
 *                  v
 *               DEAD_LETTER <-- needs human inspection
 *
 * DESIGN NOTE:
 * Storing status in the database lets us:
 * - Query "how many emails failed in the last hour?"
 * - Replay DEAD_LETTER jobs after fixing a provider issue.
 * - Build a dashboard showing pipeline health in real time.
 */
public enum JobStatus {

    /**
     * Job created but no worker has picked it up yet.
     * This is the initial state after fanout.
     */
    PENDING,

    /**
     * A worker is actively trying to send this notification.
     * If the application crashes while a job is PROCESSING,
     * the job stays in this state — useful for finding orphaned jobs.
     */
    PROCESSING,

    /**
     * The notification provider accepted the message.
     * Note: "delivered" here means the provider accepted it.
     * Actual delivery to the end device is outside our control.
     */
    DELIVERED,

    /**
     * The delivery attempt failed (provider error, network issue, etc.).
     * The retry engine will pick this up and requeue it.
     */
    FAILED,

    /**
     * The job is queued for another delivery attempt.
     * The retry count tracks how many times we have tried.
     */
    RETRYING,

    /**
     * Maximum retries exceeded. The job is parked here for inspection.
     * Monitor DLQ depth — a spike indicates a systemic provider problem.
     */
    DEAD_LETTER
}
