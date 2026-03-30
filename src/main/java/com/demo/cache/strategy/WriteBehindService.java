package com.demo.cache.strategy;

import com.demo.cache.metrics.CacheMetricsService;
import com.demo.cache.model.Product;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Write-Behind (Write-Back) — writes go to cache immediately; DB write is asynchronous.
 *
 * <p><b>How it works:</b>
 * <ol>
 *   <li>Write updates cache immediately → client gets fast acknowledgment</li>
 *   <li>Write is queued in a "dirty set" in Redis</li>
 *   <li>A background scheduler flushes dirty entries to the DB</li>
 *   <li>On flush failure: retry logic / DLQ (dead letter queue)</li>
 * </ol>
 *
 * <p><b>Advantages:</b>
 * <ul>
 *   <li><b>Lowest write latency</b> — client doesn't wait for DB</li>
 *   <li>DB absorbs writes in batches → higher DB throughput, fewer round trips</li>
 *   <li>Natural write coalescing: rapid updates to the same key = one DB write</li>
 * </ul>
 *
 * <p><b>Disadvantages:</b>
 * <ul>
 *   <li><b>Data loss risk</b>: if Redis goes down before flush, writes are lost</li>
 *   <li>DB and cache are temporarily inconsistent (acceptable for some use cases)</li>
 *   <li>More complex: requires flush scheduler, retry logic, DLQ</li>
 * </ul>
 *
 * <p><b>When to use:</b>
 * High write throughput with acceptable eventual consistency: view counts, like counts,
 * session data, shopping cart state, real-time leaderboards.
 *
 * <p><b>When NOT to use:</b>
 * Financial transactions, inventory deductions, anything requiring ACID guarantees.
 *
 * <p><b>Empower use case:</b>
 * User activity events (page views, feature usage) — high write volume, analytics-only,
 * eventual consistency is fine.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class WriteBehindService {

    private static final String KEY_PREFIX  = "write-behind:product:";
    private static final String DIRTY_SET   = "write-behind:dirty";  // Redis SET of dirty keys
    private static final Duration TTL       = Duration.ofMinutes(15);
    private static final int FLUSH_BATCH    = 50; // max items per flush cycle

    private final RedisTemplate<String, Object> redisTemplate;
    private final CacheMetricsService metrics;

    // In-memory retry counter (in production: use Redis HASH for distributed state)
    private final ConcurrentHashMap<String, Integer> retryCount = new ConcurrentHashMap<>();

    /**
     * Write — fast path: cache immediately, queue for async DB flush.
     *
     * <p>Client gets an instant response. DB write happens asynchronously.
     * Use this pattern when write latency matters more than write durability.
     */
    public Product write(String productId, Product product) {
        product.setLastUpdated(Instant.now());
        String key = KEY_PREFIX + productId;

        // 1. Write to cache immediately
        redisTemplate.opsForValue().set(key, product, TTL);

        // 2. Mark as dirty — the flush scheduler will pick this up
        redisTemplate.opsForSet().add(DIRTY_SET, productId);

        log.info("[WRITE-BEHIND] Cached immediately, queued for DB flush productId={}", productId);
        metrics.recordWrite("write-behind", productId);
        return product;
    }

    /**
     * Read — always serves from cache. Falls back to DB only on complete miss.
     */
    public Product read(String productId) {
        String key = KEY_PREFIX + productId;
        Object cached = redisTemplate.opsForValue().get(key);
        if (cached != null) {
            metrics.recordHit("write-behind", productId);
            return (Product) cached;
        }

        metrics.recordMiss("write-behind", productId);
        log.debug("[WRITE-BEHIND] MISS — fetching from DB productId={}", productId);
        Product product = Product.simulateDbFetch(productId);
        redisTemplate.opsForValue().set(key, product, TTL);
        return product;
    }

    /**
     * Flush scheduler — runs every 5 seconds, drains the dirty set to the DB.
     *
     * <p>In production:
     * <ul>
     *   <li>Use a more durable queue (Kafka, SQS) instead of Redis SET for the dirty queue</li>
     *   <li>Add exponential backoff on DB failures</li>
     *   <li>Route failed flushes to a DLQ for manual inspection</li>
     *   <li>Use a distributed lock so only one instance flushes at a time</li>
     * </ul>
     */
    @Scheduled(fixedDelay = 5000)
    @Async
    public void flushDirtyToDb() {
        Set<Object> dirtyIds = redisTemplate.opsForSet().members(DIRTY_SET);
        if (dirtyIds == null || dirtyIds.isEmpty()) return;

        List<Object> batch = new ArrayList<>(dirtyIds).subList(0, Math.min(FLUSH_BATCH, dirtyIds.size()));
        log.debug("[WRITE-BEHIND] Flushing {} dirty entries to DB", batch.size());

        for (Object id : batch) {
            String productId = id.toString();
            try {
                flushOne(productId);
                redisTemplate.opsForSet().remove(DIRTY_SET, productId);
                retryCount.remove(productId);
            } catch (Exception e) {
                int attempts = retryCount.merge(productId, 1, Integer::sum);
                log.error("[WRITE-BEHIND] DB flush failed productId={} attempt={}: {}", productId, attempts, e.getMessage());
                if (attempts >= 3) {
                    log.error("[WRITE-BEHIND] MAX RETRIES exceeded for productId={} — moving to DLQ", productId);
                    moveToDlq(productId);
                    redisTemplate.opsForSet().remove(DIRTY_SET, productId);
                    retryCount.remove(productId);
                }
            }
        }
    }

    private void flushOne(String productId) {
        String key = KEY_PREFIX + productId;
        Object cached = redisTemplate.opsForValue().get(key);
        if (cached != null) {
            // Simulate DB upsert
            log.info("[WRITE-BEHIND] DB FLUSH productId={}", productId);
            metrics.recordFlush("write-behind", productId);
        }
    }

    private void moveToDlq(String productId) {
        redisTemplate.opsForList().rightPush("write-behind:dlq", productId);
        log.warn("[WRITE-BEHIND] DLQ productId={}", productId);
    }

    public Map<String, Object> stats() {
        Long dirtyCount = redisTemplate.opsForSet().size(DIRTY_SET);
        Long dlqCount   = redisTemplate.opsForList().size("write-behind:dlq");
        return Map.of(
            "pattern",     "Write-Behind (Write-Back)",
            "keyPrefix",   KEY_PREFIX,
            "dirtyQueue",  DIRTY_SET,
            "dirtyCount",  dirtyCount != null ? dirtyCount : 0,
            "dlqCount",    dlqCount != null ? dlqCount : 0,
            "hitCount",    metrics.getHitCount("write-behind"),
            "missCount",   metrics.getMissCount("write-behind"),
            "hitRate",     metrics.getHitRate("write-behind"),
            "flushCount",  metrics.getFlushCount("write-behind"),
            "description", "Writes cached immediately, flushed to DB async every 5s. Risk: data loss on Redis failure."
        );
    }
}
