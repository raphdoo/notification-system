package com.example.notification.service;

import com.example.notification.model.NotificationEvent;
import com.example.notification.repository.UserFollowerRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Resolves the list of users who should receive a given notification event.
 *
 * TWO RESOLUTION STRATEGIES:
 *
 *   resolveRecipients()       — returns a flat List<Long>.
 *     For event types with a small, bounded recipient set (1–thousands).
 *     Processed in a single transaction by FanoutService.
 *
 *   streamFollowerBatches()   — returns a lazy Stream<List<Long>> of pages.
 *     For NEW_POST and any other event type with an unbounded recipient set.
 *     Pages are fetched one at a time from MySQL using cursor-based pagination.
 *     FanoutService commits each page in its own transaction.
 *
 * CURSOR-BASED PAGINATION vs OFFSET:
 * The follower query uses WHERE follower_id > :lastSeenId rather than
 * LIMIT x OFFSET y. With OFFSET, MySQL scans and discards all rows before
 * the offset on every page — at page 1000 with batch size 1000, that means
 * reading 1,000,000 rows to return 1,000. With a cursor, MySQL uses the
 * (author_id, follower_id) index to seek directly to the next page.
 * Every page is O(batch_size) regardless of depth in the result set.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class RecipientResolver {

    private final UserFollowerRepository followerRepository;

    @Value("${notification.fanout.batch-size:1000}")
    private int batchSize;

    /**
     * Returns a flat list of recipients for events with a bounded audience.
     * Called by FanoutService for all event types except NEW_POST.
     */
    public List<Long> resolveRecipients(NotificationEvent event) {
        log.debug("Resolving recipients for event type: {}", event.getEventType());

        return switch (event.getEventType()) {

            // ORDER_SHIPPED: notify only the customer who placed the order.
            case "ORDER_SHIPPED" -> List.of(event.getUserId());

            // NEW_FOLLOWER: notify the user who gained the follower.
            case "NEW_FOLLOWER" -> List.of(event.getUserId());

            // PRICE_ALERT: in production, query a subscriptions table for all
            // users who set an alert for this symbol.
            // Stub: returns only the event's own userId.
            case "PRICE_ALERT" -> List.of(event.getUserId());

            // NEW_POST must NOT use this path — its recipient set is unbounded.
            // FanoutService.processEvent() routes NEW_POST to streamFollowerBatches().
            case "NEW_POST" -> {
                log.warn("NEW_POST incorrectly routed to resolveRecipients(). " +
                        "FanoutService should call streamFollowerBatches() instead.");
                yield Collections.emptyList();
            }

            default -> {
                log.warn("Unknown event type '{}' — no recipients resolved.", event.getEventType());
                yield Collections.emptyList();
            }
        };
    }

    /**
     * Returns the follower list as a lazy stream of pages backed by MySQL.
     *
     * Each page is fetched via a cursor query:
     *   SELECT follower_id FROM user_follower
     *   WHERE author_id = ? AND follower_id > ? ORDER BY follower_id LIMIT ?
     *
     * Memory usage is O(batchSize) regardless of how many followers exist.
     * The stream is sequential — one page is fully processed and committed
     * before the next is fetched.
     *
     * TRANSACTION CONTRACT:
     * This method is NOT @Transactional. The caller (FanoutService.processBatch)
     * is @Transactional and wraps each page in its own transaction. Do not wrap
     * the entire stream iteration in a single transaction.
     *
     * @param authorId The user whose followers should be notified.
     * @return Lazy stream of follower ID pages.
     */
    public Stream<List<Long>> streamFollowerBatches(Long authorId) {
        log.info("Opening cursor-based follower stream for author={}, batchSize={}",
                authorId, batchSize);

        Iterable<List<Long>> pages = () -> new CursorFollowerIterator(authorId);
        return StreamSupport.stream(pages.spliterator(), /* parallel= */ false);
    }

    // -------------------------------------------------------------------------
    // INNER CLASS: CursorFollowerIterator
    // Fetches follower pages using cursor-based pagination against MySQL.
    // -------------------------------------------------------------------------

    /**
     * Stateful cursor iterator that fetches one page of follower IDs at a time.
     *
     * The cursor is the follower_id of the last row seen. Each page query uses
     * WHERE follower_id > cursor, which MySQL resolves via the
     * idx_author_follower (author_id, follower_id) index — no full scans.
     */
    private class CursorFollowerIterator implements Iterator<List<Long>> {

        private final Long authorId;
        private long cursor = 0L;        // Start before the smallest possible ID
        private List<Long> nextPage;
        private boolean exhausted = false;

        CursorFollowerIterator(Long authorId) {
            this.authorId = authorId;
            advance();  // pre-fetch first page so hasNext() is accurate
        }

        @Override
        public boolean hasNext() {
            return !exhausted;
        }

        @Override
        public List<Long> next() {
            if (exhausted) {
                throw new NoSuchElementException("No more follower pages for author " + authorId);
            }
            List<Long> page = nextPage;
            // Update cursor to the last follower_id on this page before fetching next.
            cursor = page.get(page.size() - 1);
            advance();
            return page;
        }

        /**
         * Fetches the next page using the current cursor position.
         * Sets exhausted=true when MySQL returns an empty page.
         */
        private void advance() {
            List<Long> page = followerRepository.findFollowerIdsByAuthorIdAfterCursor(
                    authorId,
                    cursor,
                    PageRequest.of(0, batchSize)  // page 0 always — cursor handles position
            );

            if (page.isEmpty()) {
                exhausted = true;
                nextPage = null;
                log.debug("Follower stream exhausted for author={} at cursor={}", authorId, cursor);
            } else {
                nextPage = page;
                log.debug("Fetched follower page: author={}, cursor={}, pageSize={}",
                        authorId, cursor, page.size());
            }
        }
    }
}
