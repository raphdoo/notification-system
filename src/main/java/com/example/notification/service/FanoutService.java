package com.example.notification.service;

import com.example.notification.model.Channel;
import com.example.notification.model.DeliveryJob;
import com.example.notification.model.JobStatus;
import com.example.notification.model.NotificationEvent;
import com.example.notification.repository.DeliveryJobRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The Fanout Engine — converts one event into many independent delivery jobs.
 *
 * TWO FANOUT STRATEGIES:
 *
 *   processEvent()          — used for events with a small, bounded recipient
 *                             set (ORDER_SHIPPED, NEW_FOLLOWER, PRICE_ALERT).
 *                             Resolves all recipients upfront, processes them
 *                             in a single @Transactional call.
 *
 *   processBatchedFanout()  — used for events with an unbounded recipient set
 *                             (NEW_POST). Streams followers in pages; each page
 *                             is committed in its own transaction. No single
 *                             transaction or heap allocation ever touches all
 *                             recipients at once.
 *
 * WHY TWO STRATEGIES?
 *
 * For 1 million followers, a single transaction would:
 *   - Hold a DB connection open for potentially minutes.
 *   - Allocate ~8 MB of heap just for the ID list before any work starts.
 *   - Risk a transaction timeout or connection pool exhaustion.
 *   - Roll back ALL work if it fails on follower #999,999.
 *
 * With per-batch transactions:
 *   - Each batch (e.g., 1000 users) commits independently.
 *   - A failure on batch 500 only rolls back that batch — batches 1–499
 *     are already committed and their jobs are already in Kafka.
 *   - Memory footprint stays constant regardless of follower count.
 *
 * PARTIAL FAILURE HANDLING:
 * If the service crashes mid-fanout (e.g., after batch 300 of 1000),
 * previously committed batches are safe — those jobs exist in the DB.
 * The Kafka event will be redelivered (manual ack in EventConsumer),
 * triggering a full re-run of processBatchedFanout(). Batches 1–300
 * will hit the idempotency constraint on DeliveryJob and be skipped.
 * Only the remaining batches will create new jobs.
 *
 * THE CRITICAL ORDER OF OPERATIONS (same for both strategies):
 *   1. Resolve recipients (who needs to be notified?)
 *   2. For each recipient, check preferences (which channels do they want?)
 *   3. For each (recipient, channel) pair:
 *      a. Render the message using the template engine
 *      b. Persist the delivery job to the database FIRST
 *      c. Publish the job to the channel-specific Kafka queue
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class FanoutService {

    private final RecipientResolver recipientResolver;
    private final UserPreferenceService preferenceService;
    private final TemplateService templateService;
    private final DeliveryJobRepository jobRepository;
    private final KafkaTemplate<String, DeliveryJob> kafkaTemplate;

    @Value("${notification.topics.email}")
    private String emailTopic;

    @Value("${notification.topics.sms}")
    private String smsTopic;

    @Value("${notification.topics.push}")
    private String pushTopic;

    @Value("${notification.topics.inapp}")
    private String inappTopic;

    // =========================================================================
    // PUBLIC ENTRY POINT
    // Called by EventConsumer for every inbound Kafka message.
    // =========================================================================

    /**
     * Routes the event to the appropriate fanout strategy based on event type.
     *
     * NEW_POST uses the batched path because it can have millions of recipients.
     * All other event types use the simple single-transaction path.
     */
    public void processEvent(NotificationEvent event) {
        log.info("Starting fanout for event {} (type: {})",
                event.getEventId(), event.getEventType());

        if ("NEW_POST".equals(event.getEventType())) {
            processBatchedFanout(event);
        } else {
            processSingleTransactionFanout(event);
        }
    }

    // =========================================================================
    // STRATEGY 1: Single-transaction fanout (bounded recipient sets)
    // =========================================================================

    /**
     * Resolves all recipients upfront and processes them in one transaction.
     *
     * Safe for event types where the full recipient list fits comfortably
     * in memory and the DB write completes well within the transaction timeout.
     * Typical use: ORDER_SHIPPED, NEW_FOLLOWER, PRICE_ALERT.
     */
    @Transactional
    public void processSingleTransactionFanout(NotificationEvent event) {
        List<Long> recipients = recipientResolver.resolveRecipients(event);

        if (recipients.isEmpty()) {
            log.info("No recipients for event {}, skipping fanout", event.getEventId());
            return;
        }

        log.info("Single-transaction fanout: event={}, recipients={}",
                event.getEventId(), recipients.size());

        int jobsCreated = 0;
        for (Long userId : recipients) {
            jobsCreated += createJobsForUser(userId, event);
        }

        log.info("Fanout complete for event {}: {} jobs created", event.getEventId(), jobsCreated);
    }

    // =========================================================================
    // STRATEGY 2: Batched fanout (unbounded recipient sets — e.g., NEW_POST)
    // =========================================================================

    /**
     * Streams followers in pages and commits each page in its own transaction.
     *
     * Memory footprint: O(batch_size), not O(total_followers).
     * Transaction scope: one batch at a time, not the entire fanout.
     *
     * HOW IT WORKS:
     *   RecipientResolver.streamFollowerBatches() returns a lazy Stream<List<Long>>.
     *   Each List<Long> is one page (default: 1000 user IDs).
     *   Pages are fetched from the follower graph one at a time — the next page
     *   is not fetched until the current page is fully processed and committed.
     *
     *   For each page, processBatch() is called — which is @Transactional,
     *   meaning all DB writes for that page are committed together before
     *   we move to the next page.
     *
     * NOTE: This method itself is NOT @Transactional.
     * If it were, all the per-batch @Transactional calls inside would join
     * the outer transaction (Spring's default REQUIRED propagation), defeating
     * the purpose entirely. The transaction boundary must be on processBatch().
     */
    public void processBatchedFanout(NotificationEvent event) {
        AtomicInteger totalJobs = new AtomicInteger(0);
        AtomicInteger batchNumber = new AtomicInteger(0);

        recipientResolver
                .streamFollowerBatches(event.getUserId())
                .forEach(batch -> {
                    int batchNum = batchNumber.incrementAndGet();
                    log.info("Processing fanout batch {}: event={}, batchSize={}",
                            batchNum, event.getEventId(), batch.size());

                    // Each call to processBatch() runs in its own transaction.
                    int jobsInBatch = processBatch(batch, event);
                    totalJobs.addAndGet(jobsInBatch);

                    log.info("Batch {} committed: {} jobs created (running total: {})",
                            batchNum, jobsInBatch, totalJobs.get());
                });

        log.info("Batched fanout complete for event {}: {} total jobs created across {} batches",
                event.getEventId(), totalJobs.get(), batchNumber.get());
    }

    /**
     * Processes one batch of recipients in a single database transaction.
     *
     * All DeliveryJob inserts for this batch are committed atomically.
     * If this batch fails, only this batch rolls back — prior batches
     * already committed are unaffected.
     *
     * @param userIds  The page of recipient user IDs to process.
     * @param event    The originating notification event.
     * @return Number of delivery jobs created in this batch.
     */
    @Transactional
    public int processBatch(List<Long> userIds, NotificationEvent event) {
        int jobsCreated = 0;
        for (Long userId : userIds) {
            jobsCreated += createJobsForUser(userId, event);
        }
        return jobsCreated;
    }

    // =========================================================================
    // SHARED HELPERS
    // =========================================================================

    /**
     * Creates and persists delivery jobs for a single user across all their
     * allowed channels. Shared by both fanout strategies.
     *
     * @return Number of jobs created for this user.
     */
    private int createJobsForUser(Long userId, NotificationEvent event) {
        List<Channel> channels = preferenceService.getAllowedChannels(
                userId, event.getEventType()
        );

        if (channels.isEmpty()) {
            log.debug("User {} has no allowed channels for event type {}",
                    userId, event.getEventType());
            return 0;
        }

        String userLanguage = preferenceService.getPreference(userId).getLanguage();
        int jobsCreated = 0;

        for (Channel channel : channels) {
            // Render once per (user, channel) — stored in the job so workers
            // don't re-render on retry attempts.
            String renderedMessage = templateService.render(
                    event.getEventType(),
                    channel,
                    userLanguage,
                    event.getPayload()
            );

            DeliveryJob job = DeliveryJob.builder()
                    .eventId(event.getEventId())
                    .userId(userId)
                    .channel(channel)
                    .status(JobStatus.PENDING)
                    .eventType(event.getEventType())
                    .renderedMessage(renderedMessage)
                    .retryCount(0)
                    .createdAt(Instant.now())
                    .updatedAt(Instant.now())
                    .build();

            // Persist FIRST, then publish to Kafka.
            // If Kafka publish fails, the PENDING job is recovered by the
            // scheduled sweep. The reverse leaves a ghost Kafka message.
            DeliveryJob savedJob = jobRepository.save(job);

            String topic = topicForChannel(channel);
            kafkaTemplate.send(topic, savedJob.getId().toString(), savedJob);

            jobsCreated++;
            log.debug("Created delivery job {} for user {} via {}",
                    savedJob.getId(), userId, channel);
        }

        return jobsCreated;
    }

    /**
     * Maps a Channel enum to its dedicated Kafka topic.
     * Separate topics mean a backlog or outage on one channel
     * never affects the throughput of another.
     */
    private String topicForChannel(Channel channel) {
        return switch (channel) {
            case EMAIL  -> emailTopic;
            case SMS    -> smsTopic;
            case PUSH   -> pushTopic;
            case IN_APP -> inappTopic;
        };
    }
}
