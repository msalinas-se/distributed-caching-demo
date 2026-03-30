package com.demo.cache.strategy;

import com.demo.cache.metrics.CacheMetricsService;
import com.demo.cache.model.Product;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

/**
 * Cache-Aside (Lazy Loading) — the most common caching pattern.
 *
 * <p><b>How it works:</b>
 * <ol>
 *   <li>Application checks cache first</li>
 *   <li>On <b>miss</b>: load from DB, write to cache, return</li>
 *   <li>On <b>hit</b>: return cached value</li>
 * </ol>
 *
 * <p><b>Advantages:</b>
 * <ul>
 *   <li>Cache only contains data that was actually requested (no cold-start waste)</li>
 *   <li>Cache failures are transparent — falls through to DB</li>
 *   <li>Works with any data store</li>
 * </ul>
 *
 * <p><b>Disadvantages:</b>
 * <ul>
 *   <li>First request always misses (cold cache)</li>
 *   <li>Potential stale data if DB is updated externally without cache invalidation</li>
 *   <li>Cache stampede risk under high concurrency on cold keys → see {@link com.demo.cache.stampede.StampedePreventionService}</li>
 * </ul>
 *
 * <p><b>Empower/Personal Capital use case:</b>
 * Account balances and portfolio snapshots — expensive DB joins, fetched per-user,
 * cached per userId with TTL matching the data refresh cadence.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class CacheAsideService {

    private static final String KEY_PREFIX = "cache-aside:product:";
    private static final Duration TTL = Duration.ofMinutes(10);

    private final RedisTemplate<String, Object> redisTemplate;
    private final CacheMetricsService metrics;

    /**
     * Get a product using the cache-aside pattern.
     *
     * <p>The application (not the cache) is responsible for loading and populating.
     * This is the key distinction from Read-through.
     */
    public Product get(String productId) {
        String key = KEY_PREFIX + productId;
        long start = System.currentTimeMillis();

        Object cached = redisTemplate.opsForValue().get(key);
        if (cached != null) {
            metrics.recordHit("cache-aside", productId);
            log.debug("[CACHE-ASIDE] HIT key={} latency={}ms", key, System.currentTimeMillis() - start);
            return (Product) cached;
        }

        // MISS — load from DB, then populate cache
        metrics.recordMiss("cache-aside", productId);
        log.debug("[CACHE-ASIDE] MISS key={} — fetching from DB", key);

        Product product = Product.simulateDbFetch(productId);
        redisTemplate.opsForValue().set(key, product, TTL);
        log.debug("[CACHE-ASIDE] POPULATED key={} ttl={} latency={}ms",
            key, TTL, System.currentTimeMillis() - start);

        return product;
    }

    /**
     * Update — write to DB first, then invalidate the cache entry.
     *
     * <p><b>Why invalidate rather than update?</b>
     * Writing the new value to the cache risks a race condition:
     * <pre>
     * Thread 1: DB write → (context switch)
     * Thread 2: DB write → cache write
     * Thread 1: cache write  ← STALE — Thread 1's write "wins" in cache, Thread 2's in DB
     * </pre>
     * Invalidation is safer: the next read misses and re-fetches the correct value.
     */
    public Product update(String productId, Product product) {
        String key = KEY_PREFIX + productId;

        // 1. Write to DB (simulated)
        product.setLastUpdated(Instant.now());
        log.info("[CACHE-ASIDE] DB write productId={}", productId);

        // 2. Invalidate cache — do NOT write new value (avoid race condition)
        redisTemplate.delete(key);
        log.info("[CACHE-ASIDE] EVICTED key={}", key);

        return product;
    }

    /**
     * Delete — remove from DB and invalidate cache.
     */
    public void delete(String productId) {
        String key = KEY_PREFIX + productId;
        log.info("[CACHE-ASIDE] DELETE productId={}", productId);
        redisTemplate.delete(key);
    }

    /**
     * Cache statistics — hit/miss/keys in this pattern's keyspace.
     */
    public Map<String, Object> stats() {
        return Map.of(
            "pattern",    "Cache-Aside (Lazy Loading)",
            "keyPrefix",  KEY_PREFIX,
            "ttl",        TTL.toString(),
            "hitCount",   metrics.getHitCount("cache-aside"),
            "missCount",  metrics.getMissCount("cache-aside"),
            "hitRate",    metrics.getHitRate("cache-aside"),
            "description", "Application manages cache lifecycle. Lazy population on miss. Evict-on-write."
        );
    }
}
