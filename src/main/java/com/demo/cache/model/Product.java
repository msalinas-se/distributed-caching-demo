package com.demo.cache.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Domain model used across all caching strategy demos.
 *
 * <p>Must implement {@link Serializable} for Redis object serialization.
 * In production, prefer JSON serialization (Jackson2JsonRedisSerializer) over
 * Java serialization to avoid classloader issues and improve readability.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Product implements Serializable {

    private String id;
    private String name;
    private String category;
    private BigDecimal price;
    private int stockQuantity;
    private String description;
    private Instant lastUpdated;

    /** Simulate a DB fetch that takes time (used in strategy demos). */
    public static Product simulateDbFetch(String id) {
        try {
            Thread.sleep(50); // simulate DB latency
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return Product.builder()
            .id(id)
            .name("Product " + id)
            .category("Electronics")
            .price(new BigDecimal("99.99"))
            .stockQuantity(100)
            .description("Fetched from database at " + Instant.now())
            .lastUpdated(Instant.now())
            .build();
    }
}
