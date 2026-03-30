package com.demo.cache;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Distributed Caching Patterns Demo.
 *
 * <p>Demonstrates four canonical caching strategies with Redis, plus:
 * <ul>
 *   <li><b>Cache-aside</b> — application manages cache lifecycle; lazy population</li>
 *   <li><b>Write-through</b> — every write updates cache + DB synchronously</li>
 *   <li><b>Write-behind</b> — writes go to cache immediately, DB asynchronously (via queue)</li>
 *   <li><b>Read-through</b> — cache fetches from DB on miss, transparent to callers</li>
 *   <li><b>Stampede prevention</b> — distributed lock prevents thundering herd on hot keys</li>
 *   <li><b>Kafka invalidation</b> — event-driven cross-instance cache invalidation</li>
 *   <li><b>Hotspot counters</b> — Redis atomic INCR for high-traffic counters, no cache thrash</li>
 *   <li><b>Hit/miss metrics</b> — Micrometer counters exposed via Prometheus + Grafana</li>
 * </ul>
 */
@SpringBootApplication
@EnableCaching
@EnableAsync
@EnableScheduling
public class DistributedCachingApplication {
    public static void main(String[] args) {
        SpringApplication.run(DistributedCachingApplication.class, args);
    }
}
