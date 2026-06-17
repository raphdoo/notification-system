package com.example.notification.controller;

import com.example.notification.model.*;
import com.example.notification.repository.DeliveryJobRepository;
import com.example.notification.repository.SentNotificationRepository;
import com.example.notification.service.UserPreferenceService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * REST API for the notification service.
 *
 * ENDPOINTS:
 *
 * POST /api/notifications/trigger
 *   Simulates an upstream service publishing a business event.
 *   In production, upstream services publish directly to Kafka.
 *   This endpoint is useful for testing and manual triggering.
 *
 * GET /api/notifications/jobs/{eventId}
 *   Returns all delivery jobs for a given event.
 *   Useful for debugging: "what happened to order notification ORD-99?"
 *
 * GET /api/notifications/jobs/status/{status}
 *   Returns all jobs in a given status (FAILED, DEAD_LETTER, etc.)
 *   Useful for monitoring dashboards.
 *
 * GET /api/preferences/{userId}
 *   Returns a user's notification preferences.
 *
 * PUT /api/preferences/{userId}
 *   Updates a user's notification preferences.
 *
 * GET /api/notifications/stats
 *   Returns aggregate counts by status.
 *   Feeds operational dashboards.
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Slf4j
public class NotificationController {

    private final KafkaTemplate<String, NotificationEvent> notificationEventKafkaTemplate;
    private final DeliveryJobRepository jobRepository;
    private final SentNotificationRepository sentNotificationRepository;
    private final UserPreferenceService preferenceService;

    // Injected from application.properties
    @org.springframework.beans.factory.annotation.Value("${notification.topics.inbound}")
    private String inboundTopic;

    // =========================================================================
    // EVENT TRIGGERING
    // =========================================================================

    /**
     * Publish a notification event to the Kafka inbound topic.
     *
     * This simulates what an upstream service (Order Service, Social Service, etc.)
     * would do. In production, those services publish directly to Kafka using
     * their own Kafka producer — they don't call this endpoint.
     *
     * IDEMPOTENCY NOTE:
     * Each call generates a new UUID eventId. If you call this twice with the
     * same payload, two separate events are created, and users get notified twice.
     * To test idempotency, manually set the same eventId in repeated requests.
     */
    @PostMapping("/notifications/trigger")
    public ResponseEntity<TriggerResponse> trigger(
            @Valid @RequestBody TriggerRequest request) {

        // Build the event with a unique ID.
        // In production, the upstream service generates this UUID.
        String eventId = UUID.randomUUID().toString();

        NotificationEvent event = NotificationEvent.builder()
                .eventId(eventId)
                .eventType(request.getEventType())
                .userId(request.getUserId())
                .payload(request.getPayload())
                .createdAt(Instant.now())
                .build();

        // Publish to Kafka. The EventConsumer will pick this up asynchronously.
        notificationEventKafkaTemplate.send(inboundTopic, eventId, event);

        log.info("Published event {} of type {} for user {}",
                eventId, request.getEventType(), request.getUserId());

        return ResponseEntity.accepted().body(new TriggerResponse(
                eventId,
                "Event published to notification pipeline. Check /api/notifications/jobs/" + eventId + " for status."
        ));
    }

    // =========================================================================
    // JOB INSPECTION
    // =========================================================================

    /**
     * Returns all delivery jobs created for a specific event.
     *
     * Use this to debug: "user says they didn't get the email for order ORD-99"
     *   GET /api/notifications/jobs/abc-123-event-id
     *   → See all 4 jobs (EMAIL, SMS, PUSH, IN_APP) and their statuses
     */
    @GetMapping("/notifications/jobs/{eventId}")
    public ResponseEntity<List<DeliveryJob>> getJobsByEvent(
            @PathVariable String eventId) {

        List<DeliveryJob> jobs = jobRepository.findByEventId(eventId);
        return ResponseEntity.ok(jobs);
    }

    /**
     * Returns all jobs in a given status.
     * Useful for monitoring FAILED and DEAD_LETTER jobs.
     *
     * Example: GET /api/notifications/jobs/status/DEAD_LETTER
     */
    @GetMapping("/notifications/jobs/status/{status}")
    public ResponseEntity<List<DeliveryJob>> getJobsByStatus(
            @PathVariable JobStatus status) {

        List<DeliveryJob> jobs = jobRepository.findByStatus(status);
        return ResponseEntity.ok(jobs);
    }

    /**
     * Returns aggregate delivery statistics.
     * Useful for a quick pipeline health check.
     */
    @GetMapping("/notifications/stats")
    public ResponseEntity<Map<String, Long>> getStats() {
        Map<String, Long> stats = Map.of(
                "pending",    jobRepository.countByStatus(JobStatus.PENDING),
                "processing", jobRepository.countByStatus(JobStatus.PROCESSING),
                "delivered",  jobRepository.countByStatus(JobStatus.DELIVERED),
                "failed",     jobRepository.countByStatus(JobStatus.FAILED),
                "retrying",   jobRepository.countByStatus(JobStatus.RETRYING),
                "dead_letter",jobRepository.countByStatus(JobStatus.DEAD_LETTER)
        );
        return ResponseEntity.ok(stats);
    }

    // =========================================================================
    // USER PREFERENCES
    // =========================================================================

    /**
     * Get a user's notification preferences.
     * Returns defaults (all channels enabled) if user hasn't configured anything.
     */
    @GetMapping("/preferences/{userId}")
    public ResponseEntity<UserPreference> getPreferences(
            @PathVariable Long userId) {

        return ResponseEntity.ok(preferenceService.getPreference(userId));
    }

    /**
     * Update a user's notification preferences.
     * Called when a user changes their settings in your app's notification panel.
     */
    @PutMapping("/preferences/{userId}")
    public ResponseEntity<UserPreference> updatePreferences(
            @PathVariable Long userId,
            @Valid @RequestBody UserPreference preference) {

        preference.setUserId(userId);
        UserPreference saved = preferenceService.savePreference(preference);
        log.info("Updated preferences for user {}: email={}, sms={}, push={}, inApp={}",
                userId,
                saved.isEmailEnabled(),
                saved.isSmsEnabled(),
                saved.isPushEnabled(),
                saved.isInAppEnabled());

        return ResponseEntity.ok(saved);
    }

    // =========================================================================
    // REQUEST / RESPONSE DTOS
    // =========================================================================

    /**
     * Request body for the /trigger endpoint.
     * Simulates what an upstream service publishes to Kafka.
     */
    @Data
    public static class TriggerRequest {

        @NotBlank(message = "eventType is required")
        private String eventType;

        @NotNull(message = "userId is required")
        private Long userId;

        // Optional variables that get interpolated into the message template.
        // Example: {"orderId": "ORD-99", "carrier": "FedEx"}
        private Map<String, String> payload;
    }

    @Data
    public static class TriggerResponse {
        private final String eventId;
        private final String message;
    }
}
