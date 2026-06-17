package com.example.notification.delivery;

import lombok.Getter;

/**
 * The result of a single delivery attempt by a NotificationSender.
 *
 * Using a result object (rather than boolean or exception) gives us:
 * - A clear success/failure signal for the worker's state machine.
 * - A failure reason that can be stored in the database for inspection.
 * - No need for try/catch in the worker — the result carries the error info.
 *
 * Usage examples:
 *   return DeliveryResult.success();
 *   return DeliveryResult.failure("Provider returned 429 Too Many Requests");
 *   return DeliveryResult.failure("Invalid device token: " + token);
 */
@Getter
public class DeliveryResult {

    /** Whether the provider accepted the notification. */
    private final boolean success;

    /**
     * Human-readable reason for failure.
     * Null if success = true.
     * Stored in delivery_job.failure_reason for DLQ inspection.
     */
    private final String failureReason;

    private DeliveryResult(boolean success, String failureReason) {
        this.success = success;
        this.failureReason = failureReason;
    }

    /** Factory method for a successful delivery. */
    public static DeliveryResult success() {
        return new DeliveryResult(true, null);
    }

    /** Factory method for a failed delivery with a reason. */
    public static DeliveryResult failure(String reason) {
        return new DeliveryResult(false, reason);
    }

    @Override
    public String toString() {
        return success
                ? "DeliveryResult{SUCCESS}"
                : "DeliveryResult{FAILURE: " + failureReason + "}";
    }
}
