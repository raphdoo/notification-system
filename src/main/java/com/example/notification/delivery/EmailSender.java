package com.example.notification.delivery;

import com.example.notification.model.DeliveryJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Delivers notifications via the EMAIL channel.
 *
 * PRODUCTION INTEGRATION:
 * Replace the stub logic with a real email provider client:
 *
 * SendGrid example:
 *   SendGrid sg = new SendGrid(apiKey);
 *   Request request = new Request();
 *   request.setMethod(Method.POST);
 *   request.setEndpoint("mail/send");
 *   Mail mail = new Mail(from, subject, to, content);
 *   request.setBody(mail.build());
 *   Response response = sg.api(request);
 *   return response.getStatusCode() == 202
 *       ? DeliveryResult.success()
 *       : DeliveryResult.failure("SendGrid returned " + response.getStatusCode());
 *
 * Postmark example:
 *   PostmarkClient client = new PostmarkClient(serverToken);
 *   Message message = new Message(from, to, subject, body);
 *   MessageResponse response = client.deliverMessage(message);
 *   return response.getErrorCode() == 0
 *       ? DeliveryResult.success()
 *       : DeliveryResult.failure(response.getMessage());
 *
 * BOUNCE HANDLING:
 * Email providers send bounce/complaint webhooks back to your service.
 * When a hard bounce arrives, you should:
 * 1. Mark the user's email as invalid in your user database.
 * 2. Disable email for their UserPreference.
 * This keeps your sender reputation healthy (high bounce rates get you blocked).
 *
 * SPAM SCORE:
 * Use your provider's inbox preview tool to check spam scores before
 * deploying new templates. Common triggers: too many links, ALL CAPS,
 * spammy words, missing unsubscribe link.
 */
@Service
@Slf4j
public class EmailSender implements NotificationSender {

    @Override
    public DeliveryResult send(DeliveryJob job) {
        try {
            log.info("Sending EMAIL to user {} for event {}",
                    job.getUserId(), job.getEventId());

            // ----------------------------------------------------------------
            // STUB: Simulates calling an email provider API.
            // In production, replace this block with a real provider SDK call.
            // ----------------------------------------------------------------
            String recipient = resolveEmailAddress(job.getUserId());
            String messageBody = job.getRenderedMessage();

            log.debug("EMAIL → To: {}, Body: {}", recipient, messageBody);

            // Simulating a successful API response from the provider.
            // A real call would check HTTP status codes or SDK response objects.
            simulateProviderCall("EMAIL", job.getUserId());

            log.info("EMAIL delivered successfully to user {}", job.getUserId());
            return DeliveryResult.success();

        } catch (Exception ex) {
            // Catch ALL exceptions here.
            // The worker needs a clean result, not an exception to handle.
            String reason = "Email send failed: " + ex.getMessage();
            log.error("EMAIL delivery failed for user {} event {}: {}",
                    job.getUserId(), job.getEventId(), reason);
            return DeliveryResult.failure(reason);
        }
    }

    /**
     * In production, this would look up the user's email address from
     * a user service or user database.
     *
     * Example: userServiceClient.getUser(userId).getEmail()
     */
    private String resolveEmailAddress(Long userId) {
        // Stub: return a placeholder address.
        return "user" + userId + "@example.com";
    }

    /**
     * Stub that simulates a provider API call.
     * Logs the call and returns without doing network I/O.
     * Remove this in production and replace with real SDK calls.
     */
    private void simulateProviderCall(String channel, Long userId) {
        log.debug("[STUB] {} provider API called for user {}", channel, userId);
        // No actual network call in this demo implementation.
        // Provider clients (SendGrid, Twilio, etc.) would go here.
    }
}
