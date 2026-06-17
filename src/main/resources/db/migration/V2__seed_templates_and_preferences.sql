-- =============================================================================
-- V2 — Seed data: notification templates and test user preferences
--
-- This replaces the DataInitializer.java @Component which used to insert
-- seed data programmatically on every startup.
--
-- WHY MOVE SEED DATA TO FLYWAY?
-- DataInitializer ran on every startup and had to guard against duplicate
-- inserts with findOrCreate logic. Flyway runs each script exactly once,
-- making seed data idempotent by design.
--
-- INSERT IGNORE is used so re-running the migration (e.g., after a
-- baseline-on-migrate reset) does not fail on the unique constraints.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Notification templates
-- One row per (event_type, channel, language).
-- Body uses {{variable}} placeholders matched against NotificationEvent.payload.
-- -----------------------------------------------------------------------------

-- ORDER_SHIPPED templates
INSERT IGNORE INTO notification_template (event_type, channel, language, subject, body)
VALUES
    ('ORDER_SHIPPED', 'EMAIL', 'en',
     'Your order {{orderId}} has shipped!',
     'Hi {{userName}}, great news — your order {{orderId}} is on its way! Your carrier is {{carrier}}. Track it here: {{trackingUrl}}'),

    ('ORDER_SHIPPED', 'SMS', 'en',
     NULL,
     'Hi {{userName}}, order {{orderId}} shipped via {{carrier}}. Track: {{trackingUrl}}'),

    ('ORDER_SHIPPED', 'PUSH', 'en',
     NULL,
     'Order {{orderId}} shipped! Tap to track your {{carrier}} delivery.'),

    ('ORDER_SHIPPED', 'IN_APP', 'en',
     NULL,
     'Your order {{orderId}} has been picked up by {{carrier}} and is on its way to you.');

-- NEW_FOLLOWER templates
INSERT IGNORE INTO notification_template (event_type, channel, language, subject, body)
VALUES
    ('NEW_FOLLOWER', 'EMAIL', 'en',
     '{{followerName}} started following you',
     'Hi {{userName}}, {{followerName}} is now following you. Check out their profile!'),

    ('NEW_FOLLOWER', 'SMS', 'en',
     NULL,
     '{{followerName}} started following you on the app.'),

    ('NEW_FOLLOWER', 'PUSH', 'en',
     NULL,
     '{{followerName}} started following you!'),

    ('NEW_FOLLOWER', 'IN_APP', 'en',
     NULL,
     '{{followerName}} is now following you.');

-- PRICE_ALERT templates
INSERT IGNORE INTO notification_template (event_type, channel, language, subject, body)
VALUES
    ('PRICE_ALERT', 'EMAIL', 'en',
     'Price alert: {{symbol}} is now {{price}}',
     'Hi {{userName}}, your price alert for {{symbol}} has been triggered. Current price: {{price}}.'),

    ('PRICE_ALERT', 'SMS', 'en',
     NULL,
     'Price alert: {{symbol}} hit {{price}}. Check your portfolio.'),

    ('PRICE_ALERT', 'PUSH', 'en',
     NULL,
     '{{symbol}} price alert: {{price}}. Tap to view.'),

    ('PRICE_ALERT', 'IN_APP', 'en',
     NULL,
     'Your price alert for {{symbol}} was triggered at {{price}}.');

-- NEW_POST templates
INSERT IGNORE INTO notification_template (event_type, channel, language, subject, body)
VALUES
    ('NEW_POST', 'EMAIL', 'en',
     '{{authorName}} posted something new',
     'Hi {{userName}}, {{authorName}} just published a new post. Check it out!'),

    ('NEW_POST', 'SMS', 'en',
     NULL,
     '{{authorName}} posted something new. Open the app to read it.'),

    ('NEW_POST', 'PUSH', 'en',
     NULL,
     '{{authorName}} posted something new!'),

    ('NEW_POST', 'IN_APP', 'en',
     NULL,
     '{{authorName}} published a new post.');

-- -----------------------------------------------------------------------------
-- Test user preferences (users 1, 2, 3 — matches DataInitializer seed users)
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO user_preference (user_id, email_enabled, sms_enabled, push_enabled, in_app_enabled, language)
VALUES
    (1, 1, 1, 1, 1, 'en'),   -- all channels on
    (2, 1, 0, 1, 1, 'en'),   -- no SMS
    (3, 0, 0, 1, 1, 'en');   -- push and in-app only

-- -----------------------------------------------------------------------------
-- Test follower relationships for user 1
-- Simulates a modest follower base so the NEW_POST batch fanout can be tested.
-- -----------------------------------------------------------------------------
INSERT IGNORE INTO user_follower (author_id, follower_id)
VALUES
    (1, 2),
    (1, 3);
