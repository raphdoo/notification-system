package com.example.notification.delivery;

import com.example.notification.model.DeliveryJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Delivers notifications via mobile PUSH (FCM/APNs).
 *
 * PRODUCTION INTEGRATION:
 *
 * Firebase Cloud Messaging (Android & web):
 *   FirebaseApp.initializeApp(options);
 *   Message message = Message.builder()
 *       .setNotification(Notification.builder()
 *           .setTitle("New Order Update")
 *           .setBody(job.getRenderedMessage())
 *           .build())
 *       .setToken(deviceToken)
 *       .build();
 *   String response = FirebaseMessaging.getInstance().send(message);
 *   return DeliveryResult.success();
 *
 * Apple Push Notification service (iOS):
 *   Use a library like Pushy or the official APNs HTTP/2 API.
 *   Handle the 410 Gone response code — it means the device token
 *   is no longer valid and should be deleted from your token store.
 *
 * PUSH-SPECIFIC CONCERNS:
 *
 * 1. DEVICE TOKEN FRESHNESS:
 *    Tokens expire, change on app reinstall, and become invalid when
 *    the user uninstalls the app. Your app client must send the new
 *    token to your backend every time it refreshes.
 *    Store tokens in a device_token table: (userId, platform, token, updatedAt).
 *
 * 2. INVALID TOKEN HANDLING:
 *    FCM returns "registration-token-not-registered" for invalid tokens.
 *    APNs returns HTTP 410 Gone.
 *    On these responses: delete the token from your store AND disable push
 *    in UserPreference. Do not retry — the device is gone.
 *
 * 3. PLATFORM DIFFERENCES:
 *    - Android: FCM handles delivery while device is offline (stores it).
 *    - iOS: APNs stores one notification while device is offline.
 *      A second push overwrites the first.
 *    - Web: Requires the browser to support Web Push and the user to
 *      grant notification permission.
 *
 * 4. PAYLOAD SIZE:
 *    FCM: max 4KB payload.
 *    APNs: max 4KB payload.
 *    Keep push messages short — they appear on lock screens.
 *
 * 5. SILENT PUSHES:
 *    Use content-available=1 (iOS) for background data syncs that
 *    don't show a visible notification but wake the app.
 */
@Service
@Slf4j
public class PushSender implements NotificationSender {

    @Override
    public DeliveryResult send(DeliveryJob job) {
        try {
            log.info("Sending PUSH to user {} for event {}",
                    job.getUserId(), job.getEventId());

            String deviceToken = resolveDeviceToken(job.getUserId());

            if (deviceToken == null || deviceToken.isBlank()) {
                // User has no registered device token.
                // This is a soft failure — don't retry, just log it.
                log.warn("No device token found for user {}, skipping PUSH",
                        job.getUserId());
                return DeliveryResult.failure("No device token registered for user");
            }

            log.debug("PUSH → Token: {}, Message: {}",
                    deviceToken, job.getRenderedMessage());

            // ----------------------------------------------------------------
            // STUB: Simulates calling FCM or APNs.
            // In production, replace this with the Firebase SDK or APNs client.
            // ----------------------------------------------------------------
            simulateProviderCall("PUSH", job.getUserId());

            log.info("PUSH delivered successfully to user {}", job.getUserId());
            return DeliveryResult.success();

        } catch (Exception ex) {
            String reason = "Push send failed: " + ex.getMessage();
            log.error("PUSH delivery failed for user {} event {}: {}",
                    job.getUserId(), job.getEventId(), reason);
            return DeliveryResult.failure(reason);
        }
    }

    /**
     * In production, query a device_token table:
     *   SELECT token FROM device_token WHERE user_id = ? AND active = true
     * Handle multiple devices per user by sending to all of them.
     */
    private String resolveDeviceToken(Long userId) {
        // Stub: return a fake token for demonstration.
        return "fcm-token-stub-" + userId;
    }

    private void simulateProviderCall(String channel, Long userId) {
        log.debug("[STUB] {} provider API called for user {}", channel, userId);
    }
}
