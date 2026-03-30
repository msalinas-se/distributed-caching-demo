package com.demo.cache.controller;

import com.demo.cache.hotspot.HotspotCounterService;
import com.demo.cache.invalidation.KafkaCacheInvalidationService;
import com.demo.cache.metrics.CacheMetricsService;
import com.demo.cache.model.Product;
import com.demo.cache.stampede.StampedePreventionService;
import com.demo.cache.strategy.CacheAsideService;
import com.demo.cache.strategy.ReadThroughService;
import com.demo.cache.strategy.WriteBehindService;
import com.demo.cache.strategy.WriteThroughService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * REST API demonstrating all caching patterns.
 *
 * <p>Each strategy is accessible via its own path prefix, making it easy to
 * compare behavior by running the same operation through different endpoints.
 *
 * <p><b>Quick demo sequence:</b>
 * <pre>
 * # 1. Cache-aside — observe HIT/MISS in logs
 * curl http://localhost:8080/cache/aside/product/P001    # MISS (loads DB)
 * curl http://localhost:8080/cache/aside/product/P001    # HIT  (from Redis)
 *
 * # 2. Write-through — cache updated on write
 * curl -X PUT http://localhost:8080/cache/write-through/product/P001 -d '{"name":"Updated",...}'
 * curl http://localhost:8080/cache/write-through/product/P001        # HIT with new value
 *
 * # 3. Write-behind — fast write, async DB flush
 * curl -X POST http://localhost:8080/cache/write-behind/product -d '{...}'  # instant ack
 * curl http://localhost:8080/cache/write-behind/stats                       # see dirty queue
 *
 * # 4. Stampede simulation — watch DB calls vs concurrent requests
 * curl "http://localhost:8080/cache/stampede/simulate/HOT_ITEM?concurrent=100"
 *
 * # 5. Hotspot counter — atomic INCR under extreme concurrency
 * curl "http://localhost:8080/cache/hotspot/demo/AAPL?concurrent=1000"
 *
 * # 6. Kafka invalidation — publish invalidation event
 * curl -X POST http://localhost:8080/cache/invalidate/product/P001
 *
 * # 7. All metrics
 * curl http://localhost:8080/cache/metrics
 * </pre>
 */
@RestController
@RequestMapping("/cache")
@RequiredArgsConstructor
@Slf4j
public class CacheDemoController {

    private final CacheAsideService cacheAside;
    private final WriteThroughService writeThrough;
    private final WriteBehindService writeBehind;
    private final ReadThroughService readThrough;
    private final StampedePreventionService stampedePrevention;
    private final HotspotCounterService hotspotCounter;
    private final KafkaCacheInvalidationService kafkaInvalidation;
    private final CacheMetricsService metrics;

    // ─── Cache-Aside ─────────────────────────────────────────────────────────

    @GetMapping("/aside/product/{id}")
    public Map<String, Object> cacheAsideGet(@PathVariable String id) {
        long start = System.currentTimeMillis();
        Product product = cacheAside.get(id);
        return Map.of("product", product, "latencyMs", System.currentTimeMillis() - start,
            "strategy", "cache-aside");
    }

    @PutMapping("/aside/product/{id}")
    public Map<String, Object> cacheAsideUpdate(@PathVariable String id, @RequestBody Product product) {
        product.setId(id);
        Product updated = cacheAside.update(id, product);
        return Map.of("product", updated, "strategy", "cache-aside",
            "note", "Cache evicted. Next GET will miss and reload from DB.");
    }

    @DeleteMapping("/aside/product/{id}")
    public Map<String, Object> cacheAsideDelete(@PathVariable String id) {
        cacheAside.delete(id);
        return Map.of("deleted", id, "strategy", "cache-aside");
    }

    @GetMapping("/aside/stats")
    public Map<String, Object> cacheAsideStats() {
        return cacheAside.stats();
    }

    // ─── Write-Through ────────────────────────────────────────────────────────

    @GetMapping("/write-through/product/{id}")
    public Map<String, Object> writeThroughGet(@PathVariable String id) {
        long start = System.currentTimeMillis();
        Product product = writeThrough.findById(id);
        return Map.of("product", product, "latencyMs", System.currentTimeMillis() - start,
            "strategy", "write-through");
    }

    @PostMapping("/write-through/product")
    public Map<String, Object> writeThroughSave(@RequestBody Product product) {
        Product saved = writeThrough.save(product);
        return Map.of("product", saved, "strategy", "write-through",
            "note", "Saved to DB AND cache simultaneously via @CachePut.");
    }

    @DeleteMapping("/write-through/product/{id}")
    public Map<String, Object> writeThroughDelete(@PathVariable String id) {
        writeThrough.delete(id);
        return Map.of("deleted", id, "strategy", "write-through",
            "note", "Deleted from DB and evicted from cache via @CacheEvict.");
    }

    @GetMapping("/write-through/stats")
    public Map<String, Object> writeThroughStats() {
        return writeThrough.stats();
    }

    // ─── Write-Behind ─────────────────────────────────────────────────────────

    @PostMapping("/write-behind/product")
    public Map<String, Object> writeBehindWrite(@RequestBody Product product) {
        long start = System.currentTimeMillis();
        Product written = writeBehind.write(product.getId(), product);
        long latency = System.currentTimeMillis() - start;
        return Map.of("product", written, "latencyMs", latency, "strategy", "write-behind",
            "note", "Cached immediately. DB write queued for async flush (every 5s).");
    }

    @GetMapping("/write-behind/product/{id}")
    public Map<String, Object> writeBehindRead(@PathVariable String id) {
        long start = System.currentTimeMillis();
        Product product = writeBehind.read(id);
        return Map.of("product", product, "latencyMs", System.currentTimeMillis() - start,
            "strategy", "write-behind");
    }

    @GetMapping("/write-behind/stats")
    public Map<String, Object> writeBehindStats() {
        return writeBehind.stats();
    }

    // ─── Read-Through ─────────────────────────────────────────────────────────

    @GetMapping("/read-through/product/{id}")
    public Map<String, Object> readThroughGet(@PathVariable String id) {
        long start = System.currentTimeMillis();
        Product product = readThrough.get(id);
        return Map.of("product", product, "latencyMs", System.currentTimeMillis() - start,
            "strategy", "read-through");
    }

    @PostMapping("/read-through/warm")
    public Map<String, Object> warmCache(@RequestBody List<String> productIds) {
        int count = readThrough.warmCache(productIds);
        return Map.of("warmed", count, "strategy", "read-through",
            "note", "Pre-populated " + count + " keys. First reads will be cache hits.");
    }

    @GetMapping("/read-through/stats")
    public Map<String, Object> readThroughStats() {
        return readThrough.stats();
    }

    // ─── Stampede Prevention ─────────────────────────────────────────────────

    @GetMapping("/stampede/product/{id}")
    public Map<String, Object> stampedeGet(@PathVariable String id) {
        long start = System.currentTimeMillis();
        Product product = stampedePrevention.get(id);
        return Map.of("product", product, "latencyMs", System.currentTimeMillis() - start,
            "strategy", "stampede-prevention");
    }

    @GetMapping("/stampede/simulate/{productId}")
    public Map<String, Object> simulateStampede(
            @PathVariable String productId,
            @RequestParam(defaultValue = "50") int concurrent) throws InterruptedException {
        return stampedePrevention.simulateStampede(productId, concurrent);
    }

    @GetMapping("/stampede/stats")
    public Map<String, Object> stampedeStats() {
        return stampedePrevention.stats();
    }

    // ─── Hotspot Counter ─────────────────────────────────────────────────────

    @PostMapping("/hotspot/view/{assetId}")
    public Map<String, Object> recordView(@PathVariable String assetId) {
        long count = hotspotCounter.recordView(assetId);
        return Map.of("assetId", assetId, "totalViews", count, "strategy", "hotspot-atomic-incr");
    }

    @GetMapping("/hotspot/stats/{assetId}")
    public Map<String, Object> hotspotStats(@PathVariable String assetId) {
        return hotspotCounter.stats(assetId);
    }

    @GetMapping("/hotspot/trending")
    public Map<String, Object> trending(@RequestParam(defaultValue = "10") int topN) {
        return Map.of("trending", hotspotCounter.getTopTrending(topN), "strategy", "hotspot-sorted-set");
    }

    @GetMapping("/hotspot/demo/{assetId}")
    public Map<String, Object> demonstrateAtomicIncrement(
            @PathVariable String assetId,
            @RequestParam(defaultValue = "1000") int concurrent) throws InterruptedException {
        return hotspotCounter.demonstrateAtomicIncrement(assetId, concurrent);
    }

    // ─── Kafka Invalidation ────────────────────────────────────────────────────

    @PostMapping("/invalidate/{entityType}/{entityId}")
    public Map<String, Object> invalidate(@PathVariable String entityType, @PathVariable String entityId) {
        kafkaInvalidation.publishInvalidation(entityType, entityId);
        return Map.of(
            "published", true,
            "entityType", entityType,
            "entityId", entityId,
            "topic", KafkaCacheInvalidationService.TOPIC,
            "note", "All service instances will evict this key from Redis upon consuming the event."
        );
    }

    @PostMapping("/invalidate/{entityType}/pattern/{pattern}")
    public Map<String, Object> invalidateByPattern(
            @PathVariable String entityType,
            @PathVariable String pattern) {
        kafkaInvalidation.publishPatternInvalidation(entityType, pattern);
        return Map.of("published", true, "entityType", entityType, "pattern", pattern);
    }

    // ─── Global metrics dashboard ─────────────────────────────────────────────

    @GetMapping("/metrics")
    public Map<String, Object> allMetrics() {
        return Map.of(
            "hitMissRates", metrics.allMetrics(),
            "writeBehind",  writeBehind.stats(),
            "stampede",     stampedePrevention.stats(),
            "note", "Full Prometheus metrics at /actuator/prometheus — import into Grafana"
        );
    }

    // ─── Demo data helper ─────────────────────────────────────────────────────

    @PostMapping("/demo/seed")
    public Map<String, Object> seedDemoData() {
        List<String> ids = List.of("AAPL", "GOOGL", "MSFT", "AMZN", "NVDA");

        // Seed all strategies
        ids.forEach(id -> {
            writeThrough.save(Product.builder()
                .id(id).name("Stock " + id).category("Equities")
                .price(new BigDecimal("100.00")).stockQuantity(1000)
                .build());
            hotspotCounter.recordViews(id, (long)(Math.random() * 10000));
        });

        int warmed = readThrough.warmCache(ids);
        return Map.of("seeded", ids, "warmed", warmed, "note", "Demo data loaded into all cache strategies.");
    }
}
