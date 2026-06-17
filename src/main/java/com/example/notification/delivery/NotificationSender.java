package com.example.notification.delivery;

import com.example.notification.model.DeliveryJob;

/**
 * Contract that every channel-specific sender must fulfil.
 *
 * DESIGN PATTERN: Strategy Pattern
 *
 * We define a common interface for all delivery channels.
 * Each channel provides its own implementation.
 *
 * WHY THIS MATTERS:
 * The delivery workers use this interface, not the concrete classes.
 * This means:
 * 1. Adding a new channel (e.g., WhatsApp) only requires:
 *    - Creating WhatsAppSender implements NotificationSender
 *    - Registering it in SenderRegistry
 *    No existing worker code changes.
 *
 * 2. In tests, you can inject a mock NotificationSender that records
 *    calls without actually sending emails/SMS.
 *
 * 3. The retry logic, idempotency checks, and metrics are all in the
 *    worker — not duplicated in each sender implementation.
 *    Each sender only knows HOW to send for its channel.
 *
 * RETURN VALUE:
 * DeliveryResult encapsulates success/failure AND the reason,
 * which the worker stores in the database for debugging and monitoring.
 */
public interface NotificationSender {

    /**
     * Sends a notification for the given delivery job.
     *
     * Implementations should:
     * - Call the external provider (SendGrid, Twilio, FCM, etc.)
     * - Return DeliveryResult.success() if the provider accepted the message.
     * - Return DeliveryResult.failure(reason) if it did not.
     * - NOT throw exceptions — catch them internally and return failure.
     *
     * Why no exceptions?
     * The worker handles all retry logic and status updates.
     * If senders throw, the worker needs try/catch everywhere.
     * If senders return a result object, the worker has a clean contract.
     */
    DeliveryResult send(DeliveryJob job);
}
