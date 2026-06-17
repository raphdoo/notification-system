package com.example.notification.delivery;

import com.example.notification.model.DeliveryJob;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Delivers notifications via the SMS channel.
 *
 * PRODUCTION INTEGRATION:
 * Replace the stub logic with Twilio, Termii, or your regional provider:
 *
 * Twilio example:
 *   Twilio.init(accountSid, authToken);
 *   Message message = Message.creator(
 *       new PhoneNumber(toNumber),
 *       new PhoneNumber(fromNumber),
 *       job.getRenderedMessage()
 *   ).create();
 *   return "queued".equals(message.getStatus().toString())
 *       ? DeliveryResult.success()
 *       : DeliveryResult.failure("Twilio status: " + message.getStatus());
 *
 * SMS-SPECIFIC CONCERNS:
 *
 * 1. MESSAGE LENGTH:
 *    A standard SMS is 160 characters. Longer messages are split into
 *    multiple parts, each billed separately. Keep templates short.
 *    Add a length check in the template service for SMS templates.
 *
 * 2. COST:
 *    SMS is expensive at scale. Implement per-user per-day limits in
 *    addition to per-minute rate limiting. A billing alarm on your
 *    Twilio/Termii account is also essential.
 *
 * 3. CARRIER RATE LIMITS:
 *    Carriers impose their own limits (e.g., 1 message/second per number
 *    in some regions). Use a dedicated SMS number pool for high volume.
 *
 * 4. INTERNATIONAL:
 *    Different countries have different regulations (e.g., India's DLT
 *    registration, US 10DLC for A2P messaging). Your SMS provider usually
 *    handles compliance but requires pre-registration.
 *
 * 5. OPT-OUT HANDLING:
 *    Users texting "STOP" must be immediately opted out.
 *    Providers handle STOP replies automatically, but you should also
 *    sync the opt-out to your UserPreference table via webhook.
 */
@Service
@Slf4j
public class SmsSender implements NotificationSender {

    @Override
    public DeliveryResult send(DeliveryJob job) {
        try {
            log.info("Sending SMS to user {} for event {}",
                    job.getUserId(), job.getEventId());

            String phoneNumber = resolvePhoneNumber(job.getUserId());
            String messageBody = job.getRenderedMessage();

            // Guard: SMS messages should stay under 160 chars to avoid
            // multi-part billing. Log a warning if the template is too long.
            if (messageBody != null && messageBody.length() > 160) {
                log.warn("SMS message for event {} exceeds 160 chars ({}). " +
                                "Consider shortening the template.",
                        job.getEventId(), messageBody.length());
            }

            log.debug("SMS → To: {}, Message: {}", phoneNumber, messageBody);

            // ----------------------------------------------------------------
            // STUB: Simulates calling Twilio or similar SMS provider API.
            // ----------------------------------------------------------------
            simulateProviderCall("SMS", job.getUserId());

            log.info("SMS delivered successfully to user {}", job.getUserId());
            return DeliveryResult.success();

        } catch (Exception ex) {
            String reason = "SMS send failed: " + ex.getMessage();
            log.error("SMS delivery failed for user {} event {}: {}",
                    job.getUserId(), job.getEventId(), reason);
            return DeliveryResult.failure(reason);
        }
    }

    /**
     * In production, look up the user's phone number from user service.
     * Example: userServiceClient.getUser(userId).getPhoneNumber()
     */
    private String resolvePhoneNumber(Long userId) {
        return "+1555000" + String.format("%04d", userId);
    }

    private void simulateProviderCall(String channel, Long userId) {
        log.debug("[STUB] {} provider API called for user {}", channel, userId);
    }
}
