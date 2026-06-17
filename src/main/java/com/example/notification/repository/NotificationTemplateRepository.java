package com.example.notification.repository;

import com.example.notification.model.Channel;
import com.example.notification.model.NotificationTemplate;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/**
 * Data access layer for notification templates.
 *
 * Templates are looked up at fanout time to render the message body
 * before creating delivery jobs.
 */
@Repository
public interface NotificationTemplateRepository extends JpaRepository<NotificationTemplate, Long> {

    /**
     * Finds the template for a given (eventType, channel, language) combination.
     *
     * Example:
     *   findByEventTypeAndChannelAndLanguage("ORDER_SHIPPED", EMAIL, "en")
     *   → returns the English email template for order shipped notifications.
     *
     * The template engine calls this, then falls back to "en" if the user's
     * preferred language has no template yet.
     */
    Optional<NotificationTemplate> findByEventTypeAndChannelAndLanguage(
            String eventType,
            Channel channel,
            String language
    );
}
