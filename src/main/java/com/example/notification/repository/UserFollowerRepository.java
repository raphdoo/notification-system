package com.example.notification.repository;

import com.example.notification.model.UserFollower;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * Repository for the user_follower table.
 *
 * Used exclusively by RecipientResolver to page through followers
 * during NEW_POST fan-out.
 *
 * QUERY DESIGN — cursor-based pagination:
 * We use WHERE follower_id > :lastSeenId rather than LIMIT/OFFSET.
 *
 * With OFFSET pagination, MySQL must scan and discard all rows before
 * the requested offset on every page. At page 1000 with a batch size of
 * 1000, that means scanning 1,000,000 rows to return 1,000.
 *
 * With cursor pagination (WHERE follower_id > lastSeenId), MySQL uses
 * the (author_id, follower_id) index to seek directly to the next page.
 * Every page is O(batch_size), regardless of position in the result set.
 *
 * REQUIREMENT:
 * The idx_author_follower index on (author_id, follower_id) in V1 migration
 * must exist for this query to be efficient. Without it, each page is a
 * full table scan on the follower table.
 */
@Repository
public interface UserFollowerRepository extends JpaRepository<UserFollower, Long> {

    /**
     * Returns one page of follower IDs for the given author, starting after
     * {@code lastSeenFollowerId}. Results are ordered by follower_id ASC,
     * which is required for stable cursor-based pagination.
     *
     * First page call:  lastSeenFollowerId = 0  (fetch from the beginning)
     * Subsequent pages: lastSeenFollowerId = last follower_id from previous page
     *
     * @param authorId           The author whose followers to fetch.
     * @param lastSeenFollowerId Cursor — only return followers with id > this value.
     * @param pageable           Must specify page size; page number is ignored
     *                           (cursor handles position, not offset).
     * @return List of follower user IDs in ascending order.
     */
    @Query("""
            SELECT uf.followerId
              FROM UserFollower uf
             WHERE uf.authorId = :authorId
               AND uf.followerId > :lastSeenFollowerId
             ORDER BY uf.followerId ASC
            """)
    List<Long> findFollowerIdsByAuthorIdAfterCursor(
            @Param("authorId") Long authorId,
            @Param("lastSeenFollowerId") Long lastSeenFollowerId,
            Pageable pageable
    );
}
