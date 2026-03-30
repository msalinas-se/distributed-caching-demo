package com.demo.cache.hotspot;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Hotspot problem resolution using Redis atomic counters.
 *
 * <p><b>The Hotspot Problem:</b>
 * In financial apps, certain data is accessed by millions of users simultaneously:
 * <ul>
 *   <li>S&P 500 index price — every portfolio dashboard reads this</li>
 *   <li>Market hours — every trade validation reads this</li>
 *   <li>Top-10 trending stocks — viewed by millions simultaneously</li>
 * </ul>
 *
 * <p>A naive cache-aside approach fails under extreme concurrency:
 * <ul>
 *   <li>All writes hit the same Redis key → network contention</li>
 *   <li>On expiry → massive stampede (even with locks)</li>
 *   <li>Counter updates require read-modify-write → race conditions</li>
 * </ul>
 *
 * <p><b>Solution 1 — Redis INCR (atomic counter):</b>
 * Redis is single-threaded. {@code INCR} is O(1) and atomic by definition.
 * No locking, no race conditions, no read-modify-write. Throughput: ~100K INCR/s per core.
 * <pre>
 * INCR product:views:AAPL → 1000001  (atomic, no concurrency issues)
 * INCRBY product:views:AAPL 5         (add 5 atomically)
 * </pre>
 *
 * <p><b>Solution 2 — Sliding Window Counter (rate + trending):</b>
 * Uses time-bucketed keys to compute trending items over a rolling window.
 * Each minute has its own key; queries sum across the last N minutes.
 * <pre>
 * INCR views:AAPL:2026-03-30T14:05   → bucket for 14:05
 * INCR views:AAPL:2026-03-30T14:06   → bucket for 14:06
 * SUM last 5 buckets = views in last 5 minutes
 * </pre>
 *
 * <p><b>Solution 3 — Leaderboard (Sorted Set):</b>
 * {@code ZADD leaderboard INCR score member} atomically increments a score
 * and maintains sort order. {@code ZREVRANGE} returns top-N in O(log N + N).
 *
 * <p><b>Fintech use case:</b>
 * Most-viewed assets, top-searched tickers, most-held positions across all users.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class HotspotCounterService {

    private static final String VIEW_KEY_PREFIX    = "hotspot:views:";
    private static final String LEADERBOARD_KEY    = "hotspot:trending";
    private static final String WINDOW_KEY_PREFIX  = "hotspot:window:";
    private static final Duration WINDOW_BUCKET_TTL = Duration.ofMinutes(10);

    private final RedisTemplate<String, Object> redisTemplate;

    // ─── Atomic View Counter ─────────────────────────────────────────────────

    /**
     * Record a view for an asset using Redis INCR — atomic, no race conditions.
     *
     * <p>Returns the new total view count.
     */
    public long recordView(String assetId) {
        String key = VIEW_KEY_PREFIX + assetId;
        Long count = redisTemplate.opsForValue().increment(key);
        log.debug("[HOTSPOT] INCR {} → {}", key, count);

        // Also update leaderboard score
        redisTemplate.opsForZSet().incrementScore(LEADERBOARD_KEY, assetId, 1.0);

        // Sliding window: bucket by current minute
        String windowKey = windowBucketKey(assetId);
        redisTemplate.opsForValue().increment(windowKey);
        redisTemplate.expire(windowKey, WINDOW_BUCKET_TTL);

        return count != null ? count : 0L;
    }

    /**
     * Record N views in bulk using INCRBY — one Redis call instead of N.
     */
    public long recordViews(String assetId, long delta) {
        String key = VIEW_KEY_PREFIX + assetId;
        Long count = redisTemplate.opsForValue().increment(key, delta);
        redisTemplate.opsForZSet().incrementScore(LEADERBOARD_KEY, assetId, delta);
        return count != null ? count : 0L;
    }

    /**
     * Get total view count for an asset.
     */
    public long getViewCount(String assetId) {
        Object count = redisTemplate.opsForValue().get(VIEW_KEY_PREFIX + assetId);
        if (count == null) return 0L;
        return count instanceof Number n ? n.longValue() : Long.parseLong(count.toString());
    }

    // ─── Sliding Window (trending in last N minutes) ──────────────────────────

    /**
     * Get views for an asset in the last N minutes using time-bucketed keys.
     *
     * <p>Each minute has its own Redis key. We sum the last N buckets.
     * Old buckets expire automatically via TTL — no cleanup needed.
     *
     * <p>This is more accurate than a single counter with TTL because it shows
     * <i>velocity</i> (views per unit time) rather than total lifetime views.
     */
    public long getViewsInLastMinutes(String assetId, int minutes) {
        Instant now = Instant.now();
        long total = 0;

        for (int i = 0; i < minutes; i++) {
            Instant bucket = now.minusSeconds((long) i * 60);
            String key = VIEW_KEY_PREFIX + assetId + ":" +
                bucket.toString().substring(0, 16).replace("T", "-").replace(":", "");
            Object count = redisTemplate.opsForValue().get(key);
            if (count != null) {
                total += count instanceof Number n ? n.longValue() : Long.parseLong(count.toString());
            }
        }
        return total;
    }

    // ─── Leaderboard (Sorted Set) ─────────────────────────────────────────────

    /**
     * Get top-N trending assets by view count.
     *
     * <p>Redis Sorted Set: O(log N) for inserts, O(log N + K) for top-K query.
     * Handles millions of entries efficiently.
     */
    public List<Map<String, Object>> getTopTrending(int topN) {
        Set<Object> topItems = redisTemplate.opsForZSet()
            .reverseRange(LEADERBOARD_KEY, 0, topN - 1);

        if (topItems == null) return List.of();

        return topItems.stream().map(item -> {
            String assetId = item.toString();
            Double score = redisTemplate.opsForZSet().score(LEADERBOARD_KEY, item);
            return (Map<String, Object>) Map.of(
                "assetId",    assetId,
                "viewCount",  score != null ? score.longValue() : 0L,
                "rank",       topItems.stream().toList().indexOf(item) + 1
            );
        }).toList();
    }

    /**
     * Reset counters for a specific asset (e.g., daily reset).
     */
    public void resetCounter(String assetId) {
        redisTemplate.delete(VIEW_KEY_PREFIX + assetId);
        redisTemplate.opsForZSet().remove(LEADERBOARD_KEY, assetId);
        log.info("[HOTSPOT] Reset counter for assetId={}", assetId);
    }

    /**
     * Demonstrate the atomic counter advantage vs a hypothetical non-atomic approach.
     *
     * <p>Fires N concurrent INCR operations using Java 21 virtual threads.
     * The final count should equal exactly N — proving atomicity.
     */
    public Map<String, Object> demonstrateAtomicIncrement(String assetId, int concurrentIncrements)
            throws InterruptedException {
        redisTemplate.delete(VIEW_KEY_PREFIX + assetId);

        long startMs = System.currentTimeMillis();

        try (var scope = java.util.concurrent.StructuredTaskScope.open()) {
            for (int i = 0; i < concurrentIncrements; i++) {
                scope.fork(() -> { recordView(assetId); return null; });
            }
            scope.join();
        }

        long finalCount = getViewCount(assetId);
        long durationMs = System.currentTimeMillis() - startMs;

        return Map.of(
            "assetId",                assetId,
            "concurrentIncrements",   concurrentIncrements,
            "finalCount",             finalCount,
            "expectedCount",          (long) concurrentIncrements,
            "isExact",                finalCount == concurrentIncrements,
            "durationMs",             durationMs,
            "throughputPerSecond",    concurrentIncrements * 1000L / Math.max(durationMs, 1),
            "result", finalCount == concurrentIncrements
                ? "PERFECT — Redis INCR is atomic. No lost updates across " + concurrentIncrements + " concurrent ops."
                : "MISMATCH — unexpected: " + finalCount + " vs " + concurrentIncrements
        );
    }

    private String windowBucketKey(String assetId) {
        String minute = Instant.now().toString().substring(0, 16)
            .replace("T", "-").replace(":", "");
        return WINDOW_KEY_PREFIX + assetId + ":" + minute;
    }

    public Map<String, Object> stats(String assetId) {
        return Map.of(
            "pattern",       "Hotspot Counter (Redis Atomic INCR)",
            "assetId",       assetId,
            "totalViews",    getViewCount(assetId),
            "last5MinViews", getViewsInLastMinutes(assetId, 5),
            "topTrending",   getTopTrending(5),
            "description",   "Redis INCR is atomic and O(1). No locks, no race conditions. ~100K ops/sec per core."
        );
    }
}
