package com.example.notification.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Represents a follower relationship between two users.
 *
 * Maps to the user_follower table created in V1 migration.
 *
 * In a production system at social scale, this table would live in a
 * dedicated social-graph service. It is included here so the batch
 * follower query in RecipientResolver has a real MySQL table to run
 * against, without requiring an external service dependency.
 *
 * When you extract the social graph into its own service, replace
 * the UserFollowerRepository query in RecipientResolver with a
 * REST or gRPC call to that service.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(
    name = "user_follower",
    uniqueConstraints = {
        @UniqueConstraint(
            name = "uq_author_follower",
            columnNames = {"author_id", "follower_id"}
        )
    },
    indexes = {
        // Covers the paginated cursor query:
        // WHERE author_id = ? AND follower_id > ? ORDER BY follower_id
        @Index(name = "idx_author_follower", columnList = "author_id, follower_id")
    }
)
public class UserFollower {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** The user being followed. */
    @Column(name = "author_id", nullable = false)
    private Long authorId;

    /** The user who follows authorId. */
    @Column(name = "follower_id", nullable = false)
    private Long followerId;
}
