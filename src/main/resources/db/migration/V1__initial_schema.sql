-- =============================================================================
-- V1 — Initial schema for the notification service
--
-- CHARACTER SET:
-- utf8mb4 is required (not utf8) because utf8 in MySQL only supports 3-byte
-- Unicode. utf8mb4 supports the full 4-byte range including emoji, which can
-- appear in user-generated content inside notification payloads.
--
-- STORAGE ENGINE:
-- InnoDB is required for all tables. It is the only MySQL engine that supports
-- ACID transactions and foreign key constraints.
--
-- TIMESTAMPS:
-- All timestamp columns use DATETIME(6) — microsecond precision — mapped from
-- Java's Instant. MySQL's TIMESTAMP type is limited to 2038 and has implicit
-- timezone conversion behaviour; DATETIME(6) avoids both problems.
--
-- ENUMS:
-- Channel and JobStatus are stored as VARCHAR(20) matching @EnumType.STRING
-- in the JPA entities. This keeps rows human-readable and allows adding new
-- enum values without an ALTER TABLE.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- delivery_job
-- One row per (recipient × channel) work item created by the fanout engine.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS delivery_job
(
    id               BIGINT          NOT NULL AUTO_INCREMENT,
    event_id         VARCHAR(255)    NOT NULL            COMMENT 'UUID of the originating NotificationEvent',
    user_id          BIGINT          NOT NULL            COMMENT 'Recipient user ID',
    channel          VARCHAR(20)     NOT NULL            COMMENT 'EMAIL | SMS | PUSH | IN_APP',
    status           VARCHAR(20)     NOT NULL            COMMENT 'PENDING | PROCESSING | DELIVERED | FAILED | RETRYING | DEAD_LETTER',
    event_type       VARCHAR(100)    NOT NULL            COMMENT 'e.g. ORDER_SHIPPED, NEW_POST',
    rendered_message LONGTEXT        NULL                COMMENT 'Pre-rendered message body stored at fanout time',
    retry_count      INT             NOT NULL DEFAULT 0  COMMENT 'Number of delivery attempts made so far',
    failure_reason   TEXT            NULL                COMMENT 'Last failure message, populated on FAILED/DEAD_LETTER',
    created_at       DATETIME(6)     NOT NULL            COMMENT 'When this job was created (fanout time)',
    updated_at       DATETIME(6)     NULL                COMMENT 'When the status last changed',
    delivered_at     DATETIME(6)     NULL                COMMENT 'When the provider accepted the message; NULL until delivered',

    PRIMARY KEY (id),

    -- Used by the retry engine: SELECT * FROM delivery_job WHERE status = 'FAILED'
    INDEX idx_job_status (status),

    -- Used by the idempotency check and event-level inspection endpoint
    INDEX idx_job_event_user_channel (event_id, user_id, channel),

    -- Used by the stuck-job cleanup: WHERE status = 'PROCESSING' AND updated_at < ?
    INDEX idx_job_status_updated (status, updated_at)

) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci
  COMMENT = 'Delivery work items created by the fanout engine';


-- -----------------------------------------------------------------------------
-- sent_notification
-- Idempotency log — one row per successfully delivered (event, user, channel).
-- The unique constraint is the last line of defence against duplicate sends.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sent_notification
(
    id       BIGINT       NOT NULL AUTO_INCREMENT,
    event_id VARCHAR(255) NOT NULL COMMENT 'UUID of the originating event',
    user_id  BIGINT       NOT NULL COMMENT 'Recipient user ID',
    channel  VARCHAR(20)  NOT NULL COMMENT 'EMAIL | SMS | PUSH | IN_APP',
    sent_at  DATETIME(6)  NOT NULL COMMENT 'When the notification was dispatched',

    PRIMARY KEY (id),

    -- THE core deduplication constraint.
    -- A duplicate INSERT here throws DataIntegrityViolationException,
    -- which DeliveryWorker catches and treats as "already sent — safe to skip".
    UNIQUE KEY uq_sent_event_user_channel (event_id, user_id, channel),

    -- Covers the idempotency SELECT before every send attempt
    INDEX idx_sent_event_user_channel (event_id, user_id, channel)

) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci
  COMMENT = 'Idempotency log; prevents duplicate notification delivery';


-- -----------------------------------------------------------------------------
-- notification_template
-- One row per (event_type × channel × language) message template.
-- Body uses {{variable}} placeholders interpolated at fanout time.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS notification_template
(
    id         BIGINT       NOT NULL AUTO_INCREMENT,
    event_type VARCHAR(100) NOT NULL COMMENT 'e.g. ORDER_SHIPPED, PRICE_ALERT',
    channel    VARCHAR(20)  NOT NULL COMMENT 'EMAIL | SMS | PUSH | IN_APP',
    language   VARCHAR(10)  NOT NULL COMMENT 'BCP-47 language tag: en, fr, es ...',
    subject    VARCHAR(500) NULL     COMMENT 'Email subject line (EMAIL channel only); may contain {{variables}}',
    body       TEXT         NOT NULL COMMENT 'Message body with {{variable}} placeholders',

    PRIMARY KEY (id),

    -- Prevents duplicate templates for the same (type, channel, language) triple
    UNIQUE KEY uq_template_type_channel_lang (event_type, channel, language)

) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci
  COMMENT = 'Notification message templates per event type, channel, and language';


-- -----------------------------------------------------------------------------
-- user_preference
-- One row per user storing their channel opt-ins, quiet hours, and language.
-- Consulted by the fanout engine before creating any delivery job.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS user_preference
(
    id                BIGINT      NOT NULL AUTO_INCREMENT,
    user_id           BIGINT      NOT NULL                COMMENT 'Unique user identifier',
    email_enabled     TINYINT(1)  NOT NULL DEFAULT 1      COMMENT '1 = opted in, 0 = opted out',
    sms_enabled       TINYINT(1)  NOT NULL DEFAULT 1,
    push_enabled      TINYINT(1)  NOT NULL DEFAULT 1,
    in_app_enabled    TINYINT(1)  NOT NULL DEFAULT 1,
    quiet_hours_start INT         NULL                    COMMENT 'Hour (0-23) when quiet period begins; NULL = no quiet hours',
    quiet_hours_end   INT         NULL                    COMMENT 'Hour (0-23) when quiet period ends; NULL = no quiet hours',
    language          VARCHAR(10) NOT NULL DEFAULT 'en'   COMMENT 'BCP-47 language tag used to select notification template',

    PRIMARY KEY (id),

    -- One preference row per user
    UNIQUE KEY uq_user_preference_user_id (user_id)

) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci
  COMMENT = 'Per-user notification channel preferences and quiet hours';


-- -----------------------------------------------------------------------------
-- user_follower
-- Stores the follower graph used by RecipientResolver for NEW_POST fanout.
--
-- WHY IN THIS SERVICE'S SCHEMA?
-- In a real system this table lives in a dedicated social-graph service.
-- It is included here so the batch follower query in RecipientResolver
-- has a real table to run against without an external dependency.
-- Replace the JPA repository query with a REST/gRPC call to your
-- social graph service when you extract it.
--
-- INDEX STRATEGY:
-- The fanout query is: SELECT follower_id FROM user_follower
--                      WHERE author_id = ? ORDER BY follower_id LIMIT ? OFFSET ?
-- The composite index (author_id, follower_id) covers this query entirely
-- (index-only scan — no table row lookup needed).
-- ORDER BY follower_id with the index ensures stable, deterministic pagination.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS user_follower
(
    id          BIGINT NOT NULL AUTO_INCREMENT,
    author_id   BIGINT NOT NULL COMMENT 'The user being followed',
    follower_id BIGINT NOT NULL COMMENT 'The user who follows author_id',

    PRIMARY KEY (id),

    -- Prevents duplicate follow relationships
    UNIQUE KEY uq_author_follower (author_id, follower_id),

    -- Covers the paginated fanout query: WHERE author_id = ? ORDER BY follower_id
    INDEX idx_author_follower (author_id, follower_id)

) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci
  COMMENT = 'Follower graph; used by RecipientResolver for NEW_POST fan-out';
