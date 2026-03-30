package com.demo.cache.strategy;

import com.demo.cache.metrics.CacheMetricsService;
import com.demo.cache.model.Product;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Map;

/**
 * Read-Through — the cache is responsible for loading data on miss, not the application.
 *
 * <p><b>How it works:</b>
 * <ol>
 *   <li>Application asks the cache for data</li>
 *   <li>On <b>hit</b>: cache returns the data</li>
 *   <li>On <b>miss</b>: <i>the cache</i> calls the DB loader, stores the result, returns it</li>
 *   <li>Application never knows whether the data came from cache or DB</li>
 * </ol>
 *
 * <p><b>Cache-aside vs Read-through:</b>
 * <pre>
 * Cache-Aside:   Application → Cache → (miss) → Application → DB → Application → Cache
 * Read-Through:  Application → Cache → (miss) → Cache → DB → Cache → Application
 * </pre>
 * In cache-aside, the application loads from DB. In read-through, the cache does.
 * Spring's {@code @Cacheable} is technically cache-aside (application-managed), but
 * we can simulate read-through by encapsulating the load function inside the cache layer.
 *
 * <p><b>Advantages:</b>
 * <ul>
 *   <li>Application code is simpler — no cache-miss handling logic</li>
 *   <li>Cache is always the single source: no risk of loading data incorrectly</li>
 *   <li>Easy to swap DB implementations without touching callers</li>
 * </ul>
 *
 * <p><b>Disadvantages:</b>
 * <ul>
 *   <li>First request always misses (same as cache-aside)</li>
 *   <li>The "cache layer" must know about the DB (couples them)</li>
 * </ul>
 *
 * <p><b>Implementation note:</b>
 * True read-through requires a CacheLoader abstraction. We implement this with a
 * {@code LoadingCache} concept: the {@link ReadThroughLoader} functional interface
 * is injected into the cache layer and called on miss. Callers only call {@link #get}.
 *
 * <p><b>Fintech use case:</b>
 * Market data, exchange rates, reference data (sector classifications, instrument metadata) —
 * read from external APIs, cached by the data layer, transparent to business logic.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ReadThroughService {

    private static final String KEY_PREFIX = "read-through:product:";
    private static final Duration TTL = Duration.ofMinutes(10);

    private final RedisTemplate<String, Object> redisTemplate;
    private final CacheMetricsService metrics;

    /**
     * Get a product via read-through: the caller does not know if data came from cache or DB.
     *
     * <p>The loader function is the "cache loader" — it's part of this cache layer,
     * not the caller. This is the key distinction from cache-aside.
     *
     * @param productId the product to fetch
     * @return product from cache or DB (transparent to caller)
     */
    public Product get(String productId) {
        return get(productId, this::defaultLoader);
    }

    /**
     * Get with a custom loader (for injecting different DB implementations or test fakes).
     */
    public Product get(String productId, ReadThroughLoader loader) {
        String key = KEY_PREFIX + productId;
        Object cached = redisTemplate.opsForValue().get(key);

        if (cached != null) {
            metrics.recordHit("read-through", productId);
            log.debug("[READ-THROUGH] HIT key={}", key);
            return (Product) cached;
        }

        // Miss — the CACHE LAYER loads from DB (not the caller)
        metrics.recordMiss("read-through", productId);
        log.info("[READ-THROUGH] MISS key={} — cache loading from DB", key);

        Product product = loader.load(productId);
        redisTemplate.opsForValue().set(key, product, TTL);
        log.debug("[READ-THROUGH] LOADED and cached key={}", key);

        return product;
    }

    /**
     * Invalidate — call when DB data changes externally.
     * Next read will transparently reload from DB via the cache loader.
     */
    public void invalidate(String productId) {
        String key = KEY_PREFIX + productId;
        redisTemplate.delete(key);
        log.info("[READ-THROUGH] EVICTED key={}", key);
    }

    /**
     * Warm the cache for a set of keys — useful at startup to pre-populate hot keys.
     * This eliminates the first-request miss for known high-traffic products.
     */
    public int warmCache(Iterable<String> productIds) {
        int count = 0;
        for (String productId : productIds) {
            String key = KEY_PREFIX + productId;
            if (Boolean.FALSE.equals(redisTemplate.hasKey(key))) {
                Product product = defaultLoader(productId);
                redisTemplate.opsForValue().set(key, product, TTL);
                count++;
            }
        }
        log.info("[READ-THROUGH] Cache warmed for {} keys", count);
        return count;
    }

    private Product defaultLoader(String productId) {
        return Product.simulateDbFetch(productId);
    }

    public Map<String, Object> stats() {
        return Map.of(
            "pattern",    "Read-Through",
            "keyPrefix",  KEY_PREFIX,
            "ttl",        TTL.toString(),
            "hitCount",   metrics.getHitCount("read-through"),
            "missCount",  metrics.getMissCount("read-through"),
            "hitRate",    metrics.getHitRate("read-through"),
            "description", "Cache loads from DB on miss. Application unaware of miss handling. Supports cache warming."
        );
    }

    @FunctionalInterface
    public interface ReadThroughLoader {
        Product load(String productId);
    }
}
