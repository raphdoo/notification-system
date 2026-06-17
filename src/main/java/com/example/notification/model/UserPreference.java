package com.example.notification.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Stores a user's notification delivery preferences.
 *
 * DESIGN PRINCIPLE FROM THE ARTICLE:
 * "If a user disabled email notifications, sending one anyway is not a
 *  product bug. It's a trust violation."
 *
 * This table is consulted by the fanout engine BEFORE creating delivery
 * jobs. If a channel is disabled, no job is created for it — meaning
 * there is zero chance of accidental delivery.
 *
 * WHAT IS STORED HERE:
 * - Per-channel enable/disable flags
 * - Quiet hours (do-not-disturb window)
 * - Language preference (used by the template engine)
 *
 * WHAT IS NOT STORED HERE:
 * - Message content (that's the template engine's job)
 * - Delivery history (that's the DeliveryJob table)
 *
 * DEFAULT BEHAVIOR:
 * If a user has no preference record, the system defaults to
 * ALL CHANNELS ENABLED (see UserPreferenceService.defaultPreference()).
 * This is the right default for a new user who hasn't configured anything yet.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(name = "user_preference")
public class UserPreference {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /**
     * The user this preference record belongs to.
     * One record per user — enforced by the unique constraint.
     */
    @Column(name = "user_id", nullable = false, unique = true)
    private Long userId;

    /**
     * Whether the user wants to receive email notifications.
     * Default: true (opted in).
     */
    @Column(name = "email_enabled", nullable = false)
    @Builder.Default
    private boolean emailEnabled = true;

    /**
     * Whether the user wants to receive SMS notifications.
     * Default: true (opted in).
     */
    @Column(name = "sms_enabled", nullable = false)
    @Builder.Default
    private boolean smsEnabled = true;

    /**
     * Whether the user wants to receive push notifications.
     * Default: true (opted in).
     */
    @Column(name = "push_enabled", nullable = false)
    @Builder.Default
    private boolean pushEnabled = true;

    /**
     * Whether the user wants in-app notifications.
     * Default: true (opted in).
     */
    @Column(name = "in_app_enabled", nullable = false)
    @Builder.Default
    private boolean inAppEnabled = true;

    /**
     * Start hour of quiet hours window (0-23, inclusive).
     * Example: quietHoursStart=22 means quiet period begins at 10 PM.
     * Null means no quiet hours configured.
     */
    @Column(name = "quiet_hours_start")
    private Integer quietHoursStart;

    /**
     * End hour of quiet hours window (0-23, inclusive).
     * Example: quietHoursEnd=7 means quiet period ends at 7 AM.
     * Null means no quiet hours configured.
     */
    @Column(name = "quiet_hours_end")
    private Integer quietHoursEnd;

    /**
     * User's preferred language for notification content.
     * Uses IETF BCP 47 language tags: "en", "fr", "es", "ar", etc.
     * The template engine uses this to select the correct template variant.
     * Default: "en"
     */
    @Column(name = "language", nullable = false)
    @Builder.Default
    private String language = "en";
}
