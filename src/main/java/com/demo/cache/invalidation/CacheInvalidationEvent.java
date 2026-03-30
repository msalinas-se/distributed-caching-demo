package com.demo.cache.invalidation;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Domain event for cache invalidation, published to Kafka.
 *
 * <p>Pattern: when a service writes to the DB, it publishes this event.
 * All service instances consuming the Kafka topic invalidate the affected cache key,
 * ensuring cross-instance consistency.
 *
 * <p><b>Why Kafka instead of Redis Pub/Sub?</b>
 * <ul>
 *   <li>Kafka is durable — missed events (instance downtime) are replayed on reconnect</li>
 *   <li>Redis Pub/Sub is fire-and-forget — offline consumers miss events and serve stale data</li>
 *   <li>Kafka provides ordering guarantees per partition</li>
 *   <li>Kafka events can be replayed for cache warm-up</li>
 * </ul>
 *
 * <p><b>Topic design:</b> {@code cache-invalidation} — one topic, all services.
 * The {@code entityType} field routes to the correct cache name.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CacheInvalidationEvent {

    /** The type of entity being invalidated (e.g., "product", "user", "account"). */
    private String entityType;

    /** The specific entity ID whose cache entry should be evicted. */
    private String entityId;

    /** When the originating write occurred. */
    private Instant occurredAt;

    /** The service instance that triggered the invalidation. */
    private String sourceInstance;

    /** Optional: the cache key pattern to invalidate (e.g., "product:*" for bulk invalidation). */
    private String cacheKeyPattern;

    /** SINGLE = evict one key, PATTERN = evict by pattern, ALL = flush entire cache. */
    private InvalidationType invalidationType;

    public enum InvalidationType {
        SINGLE,
        PATTERN,
        ALL
    }

    public static CacheInvalidationEvent forProduct(String productId, String sourceInstance) {
        return CacheInvalidationEvent.builder()
            .entityType("product")
            .entityId(productId)
            .occurredAt(Instant.now())
            .sourceInstance(sourceInstance)
            .invalidationType(InvalidationType.SINGLE)
            .build();
    }

    public static CacheInvalidationEvent bulkByPattern(String entityType, String pattern, String sourceInstance) {
        return CacheInvalidationEvent.builder()
            .entityType(entityType)
            .entityId("*")
            .cacheKeyPattern(pattern)
            .occurredAt(Instant.now())
            .sourceInstance(sourceInstance)
            .invalidationType(InvalidationType.PATTERN)
            .build();
    }
}
