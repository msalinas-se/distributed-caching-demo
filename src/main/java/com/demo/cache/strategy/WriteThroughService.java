package com.demo.cache.strategy;

import com.demo.cache.config.RedisConfig;
import com.demo.cache.metrics.CacheMetricsService;
import com.demo.cache.model.Product;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;

/**
 * Write-Through — every write updates both cache and DB synchronously.
 *
 * <p><b>How it works:</b>
 * <ol>
 *   <li>Write operation goes to DB <i>and</i> cache in one transaction</li>
 *   <li>Cache is always up-to-date after a write</li>
 *   <li>Reads hit cache (no stale data after writes)</li>
 * </ol>
 *
 * <p><b>Advantages:</b>
 * <ul>
 *   <li>Cache is always consistent with DB after writes</li>
 *   <li>No stale data window (unlike cache-aside where TTL controls staleness)</li>
 *   <li>Good for read-heavy, write-infrequent data</li>
 * </ul>
 *
 * <p><b>Disadvantages:</b>
 * <ul>
 *   <li>Write latency = DB latency + cache latency (both in the critical path)</li>
 *   <li>Cache pollution: items written but rarely read still consume cache memory</li>
 *   <li>Requires cache to be available on every write path</li>
 * </ul>
 *
 * <p>Uses Spring's {@code @Cacheable}/{@code @CachePut}/{@code @CacheEvict} annotations
 * backed by RedisCacheManager (configured in {@link RedisConfig}).
 *
 * <p><b>Fintech use case:</b>
 * User account preferences, notification settings, feature flags — written infrequently
 * but read on every API call. Write-through ensures reads are always fast.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class WriteThroughService {

    private final CacheMetricsService metrics;

    /**
     * Read — serves from cache on hit, loads from DB and populates cache on miss.
     *
     * <p>{@code @Cacheable} checks the cache first. On miss, the method runs (DB fetch)
     * and the return value is stored in Redis automatically by Spring.
     */
    @Cacheable(value = RedisConfig.CACHE_WRITE_THROUGH, key = "#productId")
    public Product findById(String productId) {
        metrics.recordMiss("write-through", productId);
        log.info("[WRITE-THROUGH] CACHE MISS — loading from DB productId={}", productId);
        return Product.simulateDbFetch(productId);
    }

    /**
     * Write — saves to DB and updates the cache atomically.
     *
     * <p>{@code @CachePut} always executes the method (DB write) AND updates the cache
     * with the return value. This is what makes it "write-through": both DB and cache
     * are updated in the same call.
     *
     * <p>Important: the method must return the entity so Spring can cache it.
     */
    @CachePut(value = RedisConfig.CACHE_WRITE_THROUGH, key = "#product.id")
    public Product save(Product product) {
        product.setLastUpdated(Instant.now());
        log.info("[WRITE-THROUGH] DB write + cache update productId={}", product.getId());
        // Simulate DB save (returns persisted entity with server-side fields set)
        return product;
    }

    /**
     * Delete — removes from DB and evicts from cache.
     *
     * <p>{@code @CacheEvict} removes the entry from Redis after the method runs.
     */
    @CacheEvict(value = RedisConfig.CACHE_WRITE_THROUGH, key = "#productId")
    public void delete(String productId) {
        log.info("[WRITE-THROUGH] DB delete + cache evict productId={}", productId);
        // Simulate DB delete
    }

    /**
     * Invalidate all entries in this cache.
     * Use with caution — triggers a thundering herd on next reads.
     */
    @CacheEvict(value = RedisConfig.CACHE_WRITE_THROUGH, allEntries = true)
    public void invalidateAll() {
        log.warn("[WRITE-THROUGH] Full cache invalidation");
    }

    public Map<String, Object> stats() {
        return Map.of(
            "pattern",    "Write-Through",
            "cache",      RedisConfig.CACHE_WRITE_THROUGH,
            "hitCount",   metrics.getHitCount("write-through"),
            "missCount",  metrics.getMissCount("write-through"),
            "hitRate",    metrics.getHitRate("write-through"),
            "description", "Writes update cache + DB synchronously. No stale data. Higher write latency."
        );
    }
}
