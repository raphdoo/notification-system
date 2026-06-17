package com.example.notification.model;

/**
 * Represents the four delivery channels supported by this notification system.
 *
 * DESIGN NOTE:
 * Using an enum (rather than String constants) gives us:
 * - Compile-time safety: you cannot accidentally pass "EMAL" as a typo.
 * - Easy switch/case handling in workers and the fanout engine.
 * - Clean serialization/deserialization with Jackson.
 *
 * Adding a new channel (e.g., WHATSAPP) only requires:
 * 1. Adding the value here.
 * 2. Creating a new WhatsAppSender implementation.
 * 3. Registering it in the SenderRegistry.
 * No other existing code needs to change (Open/Closed Principle).
 */
public enum Channel {

    /**
     * EMAIL — Async, relatively cheap, high information density.
     * Best for: order confirmations, receipts, account updates.
     * Concern: bounce rate, spam score, provider rate limits.
     */
    EMAIL,

    /**
     * SMS — Fast, high open rate, but expensive per message.
     * Best for: OTP codes, urgent security alerts.
     * Concern: cost, strict carrier rate limits, no rich formatting.
     */
    SMS,

    /**
     * PUSH — Real-time, device-dependent.
     * Best for: live alerts, chat messages, score updates.
     * Concern: requires fresh device token, user can revoke permission,
     *          unreliable if device is offline.
     */
    PUSH,

    /**
     * IN_APP — Requires user to be inside the application.
     * Best for: activity feeds, non-critical updates, badges.
     * Concern: user must open the app to see it. Not suitable for
     *          urgent notifications that must reach the user immediately.
     */
    IN_APP
}
