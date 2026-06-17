package com.example.notification.delivery;

import com.example.notification.model.DeliveryJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Delivers notifications via the IN-APP channel.
 *
 * WHAT "IN-APP" MEANS:
 * When the user opens your application, they see a notification bell/badge
 * with unread items. In-app notifications are stored in the database and
 * surfaced via a REST endpoint or WebSocket.
 *
 * ARCHITECTURE OPTIONS:
 *
 * Option A — Polling:
 *   Client calls GET /api/notifications every 30 seconds.
 *   Simple, but creates constant server load.
 *   Fine for low-frequency notifications (activity feeds, etc.)
 *
 * Option B — WebSocket (recommended for real-time):
 *   Server pushes notification to connected clients instantly.
 *   Use Spring WebSocket / STOMP:
 *
 *   @Controller
 *   public class NotificationWebSocketController {
 *       @Autowired SimpMessagingTemplate messagingTemplate;
 *
 *       // Called from InAppSender after saving to DB
 *       public void push(Long userId, String message) {
 *           messagingTemplate.convertAndSendToUser(
 *               userId.toString(),
 *               "/queue/notifications",
 *               message
 *           );
 *       }
 *   }
 *
 * Option C — Server-Sent Events (SSE):
 *   One-directional stream from server to browser.
 *   Good for notification feeds without full WebSocket overhead.
 *
 * IN-APP-SPECIFIC CONCERNS:
 *
 * 1. READ/UNREAD STATE:
 *    Your in-app notification entity needs isRead=false on creation.
 *    Client calls PATCH /notifications/{id}/read to mark as read.
 *
 * 2. PAGINATION:
 *    Users accumulate notifications over time. Never return all notifications
 *    in one query. Use cursor-based pagination (WHERE id < cursor LIMIT 20).
 *
 * 3. RETENTION POLICY:
 *    Delete or archive in-app notifications older than 90 days to keep
 *    the table from growing indefinitely.
 *
 * 4. BADGE COUNTS:
 *    SELECT COUNT(*) WHERE userId = ? AND isRead = false
 *    Cache this count per user in Redis for high-traffic apps.
 */
@Service
@Slf4j
public class InAppSender implements NotificationSender {

    @Override
    public DeliveryResult send(DeliveryJob job) {
        try {
            log.info("Creating IN-APP notification for user {} event {}",
                    job.getUserId(), job.getEventId());

            // ----------------------------------------------------------------
            // In a full implementation this would:
            // 1. Save an InAppNotification entity to the database.
            // 2. If the user has an active WebSocket session, push immediately.
            // 3. Otherwise, the notification waits in the DB for next login.
            // ----------------------------------------------------------------

            // Example entity save (stubbed here):
            // InAppNotification notification = InAppNotification.builder()
            //     .userId(job.getUserId())
            //     .eventId(job.getEventId())
            //     .message(job.getRenderedMessage())
            //     .isRead(false)
            //     .createdAt(Instant.now())
            //     .build();
            // inAppNotificationRepository.save(notification);
            //
            // // If user is connected via WebSocket, push immediately.
            // webSocketService.pushIfConnected(job.getUserId(), notification);

            log.debug("IN-APP → User: {}, Message: {}",
                    job.getUserId(), job.getRenderedMessage());

            log.info("IN-APP notification created for user {}", job.getUserId());
            return DeliveryResult.success();

        } catch (Exception ex) {
            String reason = "In-app notification failed: " + ex.getMessage();
            log.error("IN-APP delivery failed for user {} event {}: {}",
                    job.getUserId(), job.getEventId(), reason);
            return DeliveryResult.failure(reason);
        }
    }
}
