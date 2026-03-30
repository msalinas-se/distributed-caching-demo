package com.demo.cache.stampede;

import com.demo.cache.metrics.CacheMetricsService;
import com.demo.cache.model.Product;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Cache Stampede (Thundering Herd) Prevention via Distributed Lock.
 *
 * <p><b>The Problem — Cache Stampede:</b>
 * When a popular cache entry expires, many concurrent requests all see a miss simultaneously
 * and all attempt to load from the DB at the same time:
 * <pre>
 * T=0: 500 req/s hitting key "product:HOT_ITEM"
 * T=10: TTL expires
 * T=10+ε: All 500 goroutines get MISS, all fire DB queries simultaneously
 *          → DB overwhelmed → cascading failure
 * </pre>
 *
 * <p><b>Solution — Distributed Lock (Redis SETNX):</b>
 * Only the first thread acquires a lock and does the DB load.
 * All other threads either wait (conservative) or return a stale value (optimistic).
 * <pre>
 * T=10+ε: Thread 1 acquires lock → loads from DB → writes to cache → releases lock
 *          Thread 2-500: fail to acquire lock → wait 100ms → retry → HIT
 * </pre>
 *
 * <p><b>Two strategies implemented:</b>
 * <ol>
 *   <li><b>Conservative (implemented here)</b>: other threads block and retry until
 *       the lock holder populates the cache</li>
 *   <li><b>Probabilistic Early Expiry</b>: recompute cache entry slightly before it expires,
 *       based on load time estimate, using a random dice roll. Only one thread "wins" the recompute
 *       each time. Formula: {@code now - (recompute_time * beta * ln(random)) > expiry_time}</li>
 * </ol>
 *
 * <p><b>Lock implementation:</b>
 * Uses Redis {@code SET key value NX PX millis} — the atomic NX (not exists) + TTL
 * prevents both double-loading and infinite locks if the holder crashes.
 *
 * <p><b>Fintech use case:</b>
 * Instrument price feeds, portfolio NAV calculations, regulatory rate tables — anything
 * high-traffic with expensive recomputation that must not DDOS the backend on expiry.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class StampedePreventionService {

    private static final String KEY_PREFIX  = "stampede:product:";
    private static final String LOCK_PREFIX = "stampede:lock:";
    private static final Duration TTL       = Duration.ofSeconds(30); // short TTL to demo expiry
    private static final Duration LOCK_TTL  = Duration.ofSeconds(5);  // max time to hold lock
    private static final int MAX_RETRIES    = 20;
    private static final long RETRY_WAIT_MS = 100;

    private final RedisTemplate<String, Object> redisTemplate;
    private final CacheMetricsService metrics;

    // Stampede statistics (count how many threads blocked vs served directly)
    private final AtomicLong lockAcquiredCount  = new AtomicLong();
    private final AtomicLong lockWaitedCount    = new AtomicLong();
    private final AtomicLong lockTimeoutCount   = new AtomicLong();

    /**
     * Get a product with stampede prevention.
     *
     * <p>On cache miss:
     * <ol>
     *   <li>Try to acquire a Redis distributed lock (SETNX)</li>
     *   <li>If we got the lock: load from DB, write to cache, release lock</li>
     *   <li>If we didn't get the lock: wait {@link #RETRY_WAIT_MS}ms and retry (up to {@link #MAX_RETRIES} times)</li>
     *   <li>If retries exhausted: fall back to direct DB load (last resort)</li>
     * </ol>
     */
    public Product get(String productId) {
        String cacheKey = KEY_PREFIX + productId;
        String lockKey  = LOCK_PREFIX + productId;

        // Fast path — cache hit
        Object cached = redisTemplate.opsForValue().get(cacheKey);
        if (cached != null) {
            metrics.recordHit("stampede-prevention", productId);
            return (Product) cached;
        }

        metrics.recordMiss("stampede-prevention", productId);
        log.info("[STAMPEDE] MISS productId={} — attempting distributed lock", productId);

        // Try to acquire the distributed lock
        Boolean acquired = redisTemplate.opsForValue()
            .setIfAbsent(lockKey, "1", LOCK_TTL);

        if (Boolean.TRUE.equals(acquired)) {
            // This thread got the lock — it is responsible for the DB load
            lockAcquiredCount.incrementAndGet();
            log.info("[STAMPEDE] LOCK ACQUIRED by {} for productId={}", Thread.currentThread().getName(), productId);
            try {
                // Double-check: another instance may have populated while we waited for SETNX
                Object refetch = redisTemplate.opsForValue().get(cacheKey);
                if (refetch != null) {
                    log.debug("[STAMPEDE] Double-check hit — key was populated while we got the lock");
                    return (Product) refetch;
                }

                // Load from DB (only this thread does this)
                Product product = Product.simulateDbFetch(productId);
                redisTemplate.opsForValue().set(cacheKey, product, TTL);
                log.info("[STAMPEDE] DB loaded and cached productId={}", productId);
                return product;
            } finally {
                // Always release the lock — even if DB load fails
                redisTemplate.delete(lockKey);
                log.debug("[STAMPEDE] LOCK RELEASED productId={}", productId);
            }

        } else {
            // Another thread holds the lock — wait for it to populate the cache
            lockWaitedCount.incrementAndGet();
            log.info("[STAMPEDE] LOCK CONTENTION productId={} — waiting for lock holder to populate cache", productId);
            return waitForCache(productId, cacheKey);
        }
    }

    /**
     * Wait for the lock-holding thread to populate the cache, with retries.
     * Falls back to a direct DB load if the lock holder takes too long.
     */
    private Product waitForCache(String productId, String cacheKey) {
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            try {
                TimeUnit.MILLISECONDS.sleep(RETRY_WAIT_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }

            Object cached = redisTemplate.opsForValue().get(cacheKey);
            if (cached != null) {
                log.debug("[STAMPEDE] Got cache value after {}ms wait productId={}",
                    (attempt + 1) * RETRY_WAIT_MS, productId);
                metrics.recordHit("stampede-prevention", productId);
                return (Product) cached;
            }
        }

        // Lock holder took too long (or crashed) — do the DB load ourselves
        lockTimeoutCount.incrementAndGet();
        log.warn("[STAMPEDE] Lock wait timeout productId={} — falling back to direct DB load", productId);
        Product product = Product.simulateDbFetch(productId);
        redisTemplate.opsForValue().set(cacheKey, product, TTL);
        return product;
    }

    /**
     * Simulate a stampede — expire a key and fire N concurrent requests.
     * Watch the lock contention in the logs and compare DB call counts to N.
     */
    public Map<String, Object> simulateStampede(String productId, int concurrentRequests) throws InterruptedException {
        // Expire the key to force a stampede
        redisTemplate.delete(KEY_PREFIX + productId);

        long dbCallsBefore  = lockAcquiredCount.get() + lockTimeoutCount.get();
        long startMs        = System.currentTimeMillis();

        // Fire concurrent requests using virtual threads (Java 21)
        try (var scope = java.util.concurrent.StructuredTaskScope.open()) {
            for (int i = 0; i < concurrentRequests; i++) {
                scope.fork(() -> { get(productId); return null; });
            }
            scope.join();
        }

        long durationMs    = System.currentTimeMillis() - startMs;
        long dbCallsAfter  = lockAcquiredCount.get() + lockTimeoutCount.get();
        long actualDbCalls = dbCallsAfter - dbCallsBefore;

        return Map.of(
            "productId",           productId,
            "concurrentRequests",  concurrentRequests,
            "actualDbCalls",       actualDbCalls,
            "dbCallsWithoutLock",  concurrentRequests,  // without protection: all go to DB
            "dbCallReduction",     concurrentRequests - actualDbCalls,
            "durationMs",          durationMs,
            "result", actualDbCalls <= 2
                ? "SUCCESS — lock prevented stampede. Only " + actualDbCalls + " DB call(s) instead of " + concurrentRequests
                : "Partial protection — " + actualDbCalls + " DB calls (check lock TTL vs DB latency)"
        );
    }

    public Map<String, Object> stats() {
        return Map.of(
            "pattern",            "Stampede Prevention (Distributed Lock)",
            "lockAcquiredCount",  lockAcquiredCount.get(),
            "lockWaitedCount",    lockWaitedCount.get(),
            "lockTimeoutCount",   lockTimeoutCount.get(),
            "lockTtl",            LOCK_TTL.toString(),
            "cacheTtl",           TTL.toString(),
            "hitCount",           metrics.getHitCount("stampede-prevention"),
            "missCount",          metrics.getMissCount("stampede-prevention"),
            "hitRate",            metrics.getHitRate("stampede-prevention"),
            "description",        "SETNX distributed lock on cache miss. Only 1 thread loads DB. Others wait and retry."
        );
    }
}
