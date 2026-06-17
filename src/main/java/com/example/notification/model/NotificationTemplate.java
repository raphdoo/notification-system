package com.example.notification.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * A message template for a specific event type, channel, and language.
 *
 * DESIGN PRINCIPLE FROM THE ARTICLE:
 * "Message content should never live in application code. Hardcoded strings
 *  in service logic create a maintenance nightmare."
 *
 * HOW IT WORKS:
 * Templates use {{variable}} placeholders that get replaced at send time.
 *
 * Example template for ORDER_SHIPPED via EMAIL:
 *   subject: "Your order {{orderId}} has shipped!"
 *   body:    "Hi {{userName}}, your order was picked up by {{carrier}}.
 *             Track it here: {{trackingUrl}}"
 *
 * The template engine replaces {{orderId}}, {{userName}}, etc.
 * with values from the NotificationEvent's payload map.
 *
 * THE COMPOSITE KEY:
 * A template is uniquely identified by (eventType + channel + language).
 * This means:
 *   - ORDER_SHIPPED + EMAIL + "en" → full email copy in English
 *   - ORDER_SHIPPED + EMAIL + "fr" → full email copy in French
 *   - ORDER_SHIPPED + SMS   + "en" → short SMS text in English
 *
 * Adding a new language for all templates only requires inserting new rows.
 * No code changes needed.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(
    name = "notification_template",
    uniqueConstraints = {
        // Ensures only one template per (eventType, channel, language) combo.
        // Prevents accidental duplicate templates.
        @UniqueConstraint(
            name = "uq_template_type_channel_lang",
            columnNames = {"event_type", "channel", "language"}
        )
    }
)
public class NotificationTemplate {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /**
     * The event type this template is for.
     * Must match the eventType values in NotificationEvent.
     * Examples: "ORDER_SHIPPED", "NEW_FOLLOWER", "PRICE_ALERT"
     */
    @Column(name = "event_type", nullable = false)
    private String eventType;

    /**
     * Which delivery channel this template is designed for.
     * EMAIL templates can be long and rich.
     * SMS templates must be short (< 160 chars ideally).
     * PUSH templates are typically 1-2 sentences.
     * IN_APP templates can be medium length.
     */
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Channel channel;

    /**
     * Language/locale for this template.
     * IETF BCP 47 format: "en", "fr", "es", etc.
     */
    @Column(nullable = false)
    private String language;

    /**
     * The email subject line. Only relevant for EMAIL channel.
     * Can also contain {{variable}} placeholders.
     * Example: "Your order {{orderId}} is on the way!"
     */
    @Column(nullable = true)
    private String subject;

    /**
     * The message body with {{variable}} placeholders.
     * For EMAIL: can be multi-paragraph HTML or plain text.
     * For SMS: keep under 160 chars to avoid multi-part messages.
     * For PUSH: keep under 100 chars for best UX on lock screens.
     */
    @Column(nullable = false, columnDefinition = "TEXT")
    private String body;
}
