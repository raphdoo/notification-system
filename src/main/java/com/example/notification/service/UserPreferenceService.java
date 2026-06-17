package com.example.notification.service;

import com.example.notification.model.Channel;
import com.example.notification.model.UserPreference;
import com.example.notification.repository.UserPreferenceRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

/**
 * Determines which notification channels are allowed for a given user.
 *
 * The fanout engine calls this before creating each delivery job.
 * If a channel is not allowed, no job is created — the preference is
 * enforced at the point of job creation, not at delivery time.
 *
 * WHY ENFORCE AT FANOUT (NOT AT DELIVERY)?
 * If we checked preferences at delivery time, we would:
 * 1. Create jobs that never deliver (wasted storage).
 * 2. Complicate the delivery worker with preference logic.
 *
 * Enforcing at fanout is cleaner: jobs that exist will be sent,
 * jobs that shouldn't exist are simply never created.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class UserPreferenceService {

    private final UserPreferenceRepository preferenceRepository;

    /**
     * Returns the list of channels the user has consented to receive
     * for this event type, respecting quiet hours if configured.
     *
     * @param userId    The user to check preferences for.
     * @param eventType The type of event (may be used for fine-grained
     *                  per-event-type preferences in future).
     * @return List of channels to create delivery jobs for.
     *         Empty list = user wants no notifications.
     */
    public List<Channel> getAllowedChannels(Long userId, String eventType) {
        // Fetch preferences, fall back to all-enabled defaults if not found.
        UserPreference prefs = preferenceRepository
                .findByUserId(userId)
                .orElseGet(this::defaultPreference);

        // Check if we're inside the user's quiet hours window.
        // During quiet hours, we suppress all channel deliveries.
        if (isQuietHoursActive(prefs)) {
            log.debug("User {} is in quiet hours, suppressing all channels", userId);
            return List.of(); // Empty = send nothing
        }

        List<Channel> allowed = new ArrayList<>();

        // Check each channel flag individually.
        // This design makes it easy to add a new channel —
        // just add a new field to UserPreference and a new check here.

        if (prefs.isEmailEnabled()) {
            allowed.add(Channel.EMAIL);
        }

        if (prefs.isSmsEnabled()) {
            allowed.add(Channel.SMS);
        }

        if (prefs.isPushEnabled()) {
            allowed.add(Channel.PUSH);
        }

        if (prefs.isInAppEnabled()) {
            allowed.add(Channel.IN_APP);
        }

        log.debug("User {} allowed channels for {}: {}", userId, eventType, allowed);
        return allowed;
    }

    /**
     * Updates or creates a user's notification preferences.
     * Called by the REST API when a user changes their settings.
     */
    public UserPreference savePreference(UserPreference preference) {
        // Check if a record already exists for this user.
        return preferenceRepository.findByUserId(preference.getUserId())
                .map(existing -> {
                    // Update the existing record.
                    existing.setEmailEnabled(preference.isEmailEnabled());
                    existing.setSmsEnabled(preference.isSmsEnabled());
                    existing.setPushEnabled(preference.isPushEnabled());
                    existing.setInAppEnabled(preference.isInAppEnabled());
                    existing.setQuietHoursStart(preference.getQuietHoursStart());
                    existing.setQuietHoursEnd(preference.getQuietHoursEnd());
                    existing.setLanguage(preference.getLanguage());
                    return preferenceRepository.save(existing);
                })
                .orElseGet(() -> preferenceRepository.save(preference));
    }

    /**
     * Returns preferences for a user, or a default if not configured.
     */
    public UserPreference getPreference(Long userId) {
        return preferenceRepository
                .findByUserId(userId)
                .orElseGet(this::defaultPreference);
    }

    // -------------------------------------------------------------------------
    // PRIVATE HELPERS
    // -------------------------------------------------------------------------

    /**
     * Default preferences for users who haven't configured anything yet.
     * New users get all channels enabled — they can opt out later.
     * Language defaults to English.
     */
    private UserPreference defaultPreference() {
        return UserPreference.builder()
                .emailEnabled(true)
                .smsEnabled(true)
                .pushEnabled(true)
                .inAppEnabled(true)
                .language("en")
                .build();
    }

    /**
     * Checks whether the current time falls within the user's quiet hours.
     *
     * EXAMPLE:
     * quietHoursStart = 22 (10 PM)
     * quietHoursEnd   = 7  (7 AM)
     * Current time    = 23:30 → QUIET (suppress notifications)
     * Current time    = 08:00 → ACTIVE (allow notifications)
     *
     * Handles the overnight wrap-around case (start > end).
     */
    private boolean isQuietHoursActive(UserPreference prefs) {
        if (prefs.getQuietHoursStart() == null || prefs.getQuietHoursEnd() == null) {
            return false; // No quiet hours configured.
        }

        int currentHour = LocalTime.now().getHour();
        int start = prefs.getQuietHoursStart();
        int end   = prefs.getQuietHoursEnd();

        if (start <= end) {
            // Same-day window: e.g., 9 AM to 5 PM
            return currentHour >= start && currentHour < end;
        } else {
            // Overnight window: e.g., 10 PM to 7 AM
            return currentHour >= start || currentHour < end;
        }
    }
}
