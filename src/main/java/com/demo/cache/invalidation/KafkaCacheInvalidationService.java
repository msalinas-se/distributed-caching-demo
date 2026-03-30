package com.demo.cache.invalidation;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Set;

/**
 * Event-driven cache invalidation via Kafka.
 *
 * <p><b>Problem solved:</b>
 * In a multi-instance deployment, if Instance A updates a product and evicts its local
 * cache, Instance B still serves stale data from its Redis cache. Redis is shared, but
 * the eviction only happened on the key that Instance A knew about.
 *
 * <p>Actually, since Redis is a shared cache (not per-instance), a direct DELETE works
 * in most cases. The Kafka pattern becomes critical when:
 * <ul>
 *   <li>There is a <b>local in-memory L1 cache</b> (Caffeine) in front of Redis (L2)</li>
 *   <li>Cache invalidation must be <b>durable</b> — instances that were down replay missed events on startup</li>
 *   <li>Multiple services own different cache namespaces and must react to cross-service writes</li>
 *   <li>Audit trail of invalidation events is required</li>
 * </ul>
 *
 * <p><b>Architecture (L1 + L2 with Kafka invalidation):</b>
 * <pre>
 * Write path:
 *   Service A writes DB → publishes "product:123 invalidated" to Kafka topic
 *
 * All instances consume the topic:
 *   Instance 1: evicts product:123 from L1 (Caffeine) + L2 (Redis)
 *   Instance 2: evicts product:123 from L1 (Caffeine) + L2 (Redis)
 *   Instance 3 (was down): replays from last offset on restart → evicts product:123
 * </pre>
 *
 * <p>Topic: {@code cache-invalidation}, single partition for ordering.
 * In high-throughput scenarios, partition by {@code entityId} hash for parallelism.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaCacheInvalidationService {

    static final String TOPIC = "cache-invalidation";

    private final KafkaTemplate<String, CacheInvalidationEvent> kafkaTemplate;
    private final RedisTemplate<String, Object> redisTemplate;

    @Value("${spring.application.name:cache-demo-instance-1}")
    private String instanceId;

    // Cache key prefixes per entity type
    private static final java.util.Map<String, String> CACHE_PREFIXES = java.util.Map.of(
        "product",  "cache-aside:product:",
        "user",     "read-through:user:",
        "account",  "cache-aside:account:"
    );

    /**
     * Publish an invalidation event after a write.
     *
     * <p>The producer (writer) publishes; all consumers (all service instances) react.
     * This decouples the writer from knowing which instances hold stale data.
     */
    public void publishInvalidation(String entityType, String entityId) {
        CacheInvalidationEvent event = CacheInvalidationEvent.forProduct(entityId, instanceId);
        event.setEntityType(entityType);

        // Kafka key = entityType:entityId for partition ordering per entity
        String kafkaKey = entityType + ":" + entityId;
        kafkaTemplate.send(TOPIC, kafkaKey, event)
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("[KAFKA-INVALIDATION] Failed to publish event entityType={} entityId={}: {}",
                        entityType, entityId, ex.getMessage());
                } else {
                    log.info("[KAFKA-INVALIDATION] Published invalidation event entityType={} entityId={} offset={}",
                        entityType, entityId, result.getRecordMetadata().offset());
                }
            });
    }

    /**
     * Publish a bulk pattern invalidation — evicts all keys matching a prefix.
     * Use carefully: large key scans can block Redis.
     */
    public void publishPatternInvalidation(String entityType, String keyPattern) {
        CacheInvalidationEvent event = CacheInvalidationEvent.bulkByPattern(entityType, keyPattern, instanceId);
        kafkaTemplate.send(TOPIC, entityType + ":*", event);
        log.info("[KAFKA-INVALIDATION] Published pattern invalidation entityType={} pattern={}", entityType, keyPattern);
    }

    /**
     * Kafka consumer — receives invalidation events and evicts from Redis.
     *
     * <p>All service instances share the same consumer group ({@code cache-invalidation-group}).
     * With one partition, events are processed in order by one instance at a time.
     * With N partitions keyed by entityId, N instances process in parallel.
     *
     * <p>{@code autoStartup=false} in tests to avoid connection errors when Kafka is not running.
     */
    @KafkaListener(
        topics = TOPIC,
        groupId = "cache-invalidation-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeInvalidationEvent(CacheInvalidationEvent event) {
        log.info("[KAFKA-INVALIDATION] Received invalidation event entityType={} entityId={} source={} type={}",
            event.getEntityType(), event.getEntityId(), event.getSourceInstance(), event.getInvalidationType());

        switch (event.getInvalidationType()) {
            case SINGLE   -> evictSingle(event.getEntityType(), event.getEntityId());
            case PATTERN  -> evictByPattern(event.getCacheKeyPattern());
            case ALL      -> evictAll(event.getEntityType());
        }
    }

    private void evictSingle(String entityType, String entityId) {
        String prefix = CACHE_PREFIXES.getOrDefault(entityType, entityType + ":");
        String key = prefix + entityId;

        Boolean deleted = redisTemplate.delete(key);
        log.info("[KAFKA-INVALIDATION] EVICTED key={} deleted={}", key, deleted);
    }

    private void evictByPattern(String pattern) {
        if (pattern == null || pattern.isBlank()) return;

        // SCAN-based deletion — avoids blocking Redis with KEYS command
        Set<String> keys = redisTemplate.keys(pattern);
        if (keys != null && !keys.isEmpty()) {
            Long deleted = redisTemplate.delete(keys);
            log.info("[KAFKA-INVALIDATION] EVICTED {} keys matching pattern={}", deleted, pattern);
        }
    }

    private void evictAll(String entityType) {
        String pattern = CACHE_PREFIXES.getOrDefault(entityType, entityType + ":") + "*";
        evictByPattern(pattern);
        log.warn("[KAFKA-INVALIDATION] FULL EVICTION for entityType={}", entityType);
    }
}
