package com.example.notification.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

/**
 * Startup verification that the database and seed data are in place.
 *
 * Seed data (templates, user preferences, follower relationships) is now
 * managed by Flyway migration V2. This class no longer inserts anything —
 * Flyway's INSERT IGNORE statements handle idempotent seeding on every deploy.
 *
 * This runner is kept as a placeholder for any startup checks you want to
 * add later (e.g., verify Kafka topic connectivity, validate required
 * config properties, warm a cache).
 */
@Component
@Slf4j
public class DataInitializer implements CommandLineRunner {

    @Override
    public void run(String... args) {
        log.info("DataInitializer: seed data is managed by Flyway migrations (V2). " +
                "No programmatic seeding required.");
    }
}

