package com.example.notification.repository;

import com.example.notification.model.UserPreference;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/**
 * Data access layer for user notification preferences.
 *
 * Consulted by the fanout engine before creating any delivery job.
 * If a user's preferences say "no email", no email job is ever created.
 */
@Repository
public interface UserPreferenceRepository extends JpaRepository<UserPreference, Long> {

    /**
     * Find preferences for a specific user.
     * Returns Optional.empty() if the user hasn't configured preferences yet.
     * In that case, UserPreferenceService returns all channels enabled.
     */
    Optional<UserPreference> findByUserId(Long userId);
}
