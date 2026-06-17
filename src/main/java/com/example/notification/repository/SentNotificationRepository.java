package com.example.notification.repository;

import com.example.notification.model.Channel;
import com.example.notification.model.SentNotification;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/**
 * Data access layer for the idempotency log.
 *
 * This repository has one critical job:
 * Answer the question "has this notification already been sent?"
 *
 * The existsByEventIdAndUserIdAndChannel method is called before every
 * delivery attempt. The database unique constraint is the hard safety net.
 */
@Repository
public interface SentNotificationRepository extends JpaRepository<SentNotification, Long> {

    /**
     * Idempotency check — called before every send attempt.
     *
     * If this returns true → skip sending, the notification already went out.
     * If this returns false → proceed with sending, then insert a record.
     *
     * Performance: this query hits the (event_id, user_id, channel) index,
     * so it is very fast even with millions of rows.
     */
    boolean existsByEventIdAndUserIdAndChannel(
            String eventId,
            Long userId,
            Channel channel
    );

    /**
     * Fetches the record if it exists.
     * Useful for audit queries: "when exactly was this notification sent?"
     */
    Optional<SentNotification> findByEventIdAndUserIdAndChannel(
            String eventId,
            Long userId,
            Channel channel
    );
}
