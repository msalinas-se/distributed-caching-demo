package com.demo.cache.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hit/miss rate metrics using Micrometer — exposed at {@code /actuator/prometheus}
 * and visualized in Grafana.
 *
 * <p>Metrics emitted:
 * <ul>
 *   <li>{@code cache.hits_total{strategy,key}} — incremented on cache hit</li>
 *   <li>{@code cache.misses_total{strategy,key}} — incremented on cache miss</li>
 *   <li>{@code cache.writes_total{strategy,key}} — incremented on write-behind writes</li>
 *   <li>{@code cache.flushes_total{strategy,key}} — incremented on write-behind DB flush</li>
 * </ul>
 *
 * <p>These feed two key Grafana panels:
 * <ul>
 *   <li><b>Hit rate gauge</b>: {@code hits / (hits + misses)} per strategy</li>
 *   <li><b>Latency savings</b>: estimated ms saved = misses × avg_db_latency - hits × avg_cache_latency</li>
 * </ul>
 *
 * <p>In production, add {@code cache.response_time} histogram (Timer) per strategy
 * to measure P99 latency difference between cache hits and misses.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class CacheMetricsService {

    private final MeterRegistry meterRegistry;

    // In-memory counters for fast hit-rate calculation (also in Prometheus via Micrometer)
    private final ConcurrentHashMap<String, AtomicLong> hitCounters   = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> missCounters  = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> writeCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> flushCounters = new ConcurrentHashMap<>();

    public void recordHit(String strategy, String key) {
        hitCounters.computeIfAbsent(strategy, k -> new AtomicLong()).incrementAndGet();
        counter("cache.hits_total", strategy, key).increment();
        log.debug("[METRICS] HIT strategy={} key={}", strategy, key);
    }

    public void recordMiss(String strategy, String key) {
        missCounters.computeIfAbsent(strategy, k -> new AtomicLong()).incrementAndGet();
        counter("cache.misses_total", strategy, key).increment();
        log.debug("[METRICS] MISS strategy={} key={}", strategy, key);
    }

    public void recordWrite(String strategy, String key) {
        writeCounters.computeIfAbsent(strategy, k -> new AtomicLong()).incrementAndGet();
        counter("cache.writes_total", strategy, key).increment();
    }

    public void recordFlush(String strategy, String key) {
        flushCounters.computeIfAbsent(strategy, k -> new AtomicLong()).incrementAndGet();
        counter("cache.flushes_total", strategy, key).increment();
    }

    public long getHitCount(String strategy) {
        return hitCounters.getOrDefault(strategy, new AtomicLong()).get();
    }

    public long getMissCount(String strategy) {
        return missCounters.getOrDefault(strategy, new AtomicLong()).get();
    }

    public long getFlushCount(String strategy) {
        return flushCounters.getOrDefault(strategy, new AtomicLong()).get();
    }

    /**
     * Hit rate as a percentage (0.0–1.0).
     * Returns 0.0 if no requests have been made yet.
     */
    public double getHitRate(String strategy) {
        long hits   = getHitCount(strategy);
        long misses = getMissCount(strategy);
        long total  = hits + misses;
        return total == 0 ? 0.0 : (double) hits / total;
    }

    /**
     * Aggregate metrics across all strategies for the dashboard endpoint.
     */
    public Map<String, Object> allMetrics() {
        List<String> strategies = List.of("cache-aside", "write-through", "write-behind", "read-through", "stampede-prevention");
        Map<String, Object> result = new ConcurrentHashMap<>();
        for (String s : strategies) {
            long hits   = getHitCount(s);
            long misses = getMissCount(s);
            result.put(s, Map.of(
                "hits",    hits,
                "misses",  misses,
                "hitRate", String.format("%.1f%%", getHitRate(s) * 100)
            ));
        }
        return result;
    }

    private Counter counter(String name, String strategy, String key) {
        return Counter.builder(name)
            .tags(List.of(
                Tag.of("strategy", strategy),
                Tag.of("key", key)
            ))
            .register(meterRegistry);
    }
}
