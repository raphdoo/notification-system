package com.example.notification.service;

import com.example.notification.model.Channel;
import com.example.notification.model.NotificationTemplate;
import com.example.notification.repository.NotificationTemplateRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Renders notification messages from templates.
 *
 * DESIGN PRINCIPLE FROM THE ARTICLE:
 * "Each notification type should have a template per channel.
 *  The email version and the SMS version of the same event are
 *  different documents — different lengths, different structures.
 *  They should be authored and stored separately."
 *
 * HOW VARIABLE INTERPOLATION WORKS:
 * Templates contain {{variableName}} placeholders.
 * The payload map from NotificationEvent provides the values.
 *
 * Example:
 *   Template: "Hi {{userName}}, your order {{orderId}} has shipped!"
 *   Payload:  {userName: "Alice", orderId: "ORD-99"}
 *   Result:   "Hi Alice, your order ORD-99 has shipped!"
 *
 * LANGUAGE FALLBACK STRATEGY:
 * 1. Try user's preferred language.
 * 2. Fall back to "en" if no template in that language exists.
 * 3. Return a safe fallback string if no template at all.
 *
 * This ensures the system never crashes due to a missing template —
 * it degrades gracefully.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class TemplateService {

    private final NotificationTemplateRepository templateRepository;

    /**
     * Pattern that matches {{variableName}} placeholders.
     * Compiled once as a constant for performance.
     *
     * Breakdown:
     *   \{\{ → literal {{
     *   ([^}]+) → capture group: one or more chars that are NOT }
     *   \}\} → literal }}
     */
    private static final Pattern PLACEHOLDER_PATTERN =
            Pattern.compile("\\{\\{([^}]+)\\}\\}");

    /**
     * Renders a notification message for the given event type, channel, and language.
     *
     * @param eventType The type of event (e.g., "ORDER_SHIPPED")
     * @param channel   The delivery channel (EMAIL, SMS, etc.)
     * @param language  The user's preferred language (e.g., "en", "fr")
     * @param payload   Variable values from the event to substitute into template
     * @return The rendered message string, ready to send.
     */
    public String render(
            String eventType,
            Channel channel,
            String language,
            Map<String, String> payload
    ) {
        // Step 1: Try to find template in user's preferred language.
        Optional<NotificationTemplate> template =
                templateRepository.findByEventTypeAndChannelAndLanguage(
                        eventType, channel, language
                );

        // Step 2: If not found in user's language, fall back to English.
        if (template.isEmpty() && !"en".equals(language)) {
            log.debug("No template for {}/{}/{}, falling back to 'en'",
                    eventType, channel, language);
            template = templateRepository.findByEventTypeAndChannelAndLanguage(
                    eventType, channel, "en"
            );
        }

        // Step 3: If still no template, return a safe fallback.
        if (template.isEmpty()) {
            log.warn("No template found for eventType={}, channel={}, language={}",
                    eventType, channel, language);
            return "You have a new notification.";
        }

        // Step 4: Interpolate variables into the template body.
        String rendered = interpolate(template.get().getBody(), payload);
        log.debug("Rendered template for {}/{}: {}", eventType, channel, rendered);
        return rendered;
    }

    /**
     * Renders just the subject line (only relevant for EMAIL channel).
     *
     * @return Rendered subject, or empty string if no subject configured.
     */
    public String renderSubject(
            String eventType,
            String language,
            Map<String, String> payload
    ) {
        return templateRepository
                .findByEventTypeAndChannelAndLanguage(eventType, Channel.EMAIL, language)
                .map(t -> t.getSubject() != null
                        ? interpolate(t.getSubject(), payload)
                        : "")
                .orElse("");
    }

    // -------------------------------------------------------------------------
    // PRIVATE HELPERS
    // -------------------------------------------------------------------------

    /**
     * Replaces all {{variableName}} placeholders in a template string
     * with the corresponding values from the payload map.
     *
     * If a variable exists in the template but not in the payload,
     * it is left as-is ({{variableName}}) rather than silently swapped
     * to an empty string — this makes missing variables visible and
     * easier to catch during development.
     *
     * @param template The raw template string with {{placeholders}}
     * @param payload  Map of variable names to replacement values
     * @return The fully interpolated string
     */
    private String interpolate(String template, Map<String, String> payload) {
        if (payload == null || payload.isEmpty()) {
            return template;
        }

        Matcher matcher = PLACEHOLDER_PATTERN.matcher(template);
        StringBuilder result = new StringBuilder();

        while (matcher.find()) {
            String variableName = matcher.group(1).trim();
            String replacement = payload.getOrDefault(variableName, matcher.group(0));
            // appendReplacement requires escaping $ and \ in the replacement.
            matcher.appendReplacement(result,
                    Matcher.quoteReplacement(replacement));
        }

        matcher.appendTail(result);
        return result.toString();
    }
}
