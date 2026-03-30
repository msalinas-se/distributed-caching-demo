package com.demo.cache.config;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.CachingConfigurer;
import org.springframework.cache.interceptor.CacheErrorHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.Map;

/**
 * Redis configuration for all caching strategies.
 *
 * <p>Key choices:
 * <ul>
 *   <li><b>JSON serialization</b> over Java serialization — human-readable in Redis,
 *       no classloader issues, interoperable across JVM languages</li>
 *   <li><b>Per-cache TTLs</b> — different data has different staleness tolerance</li>
 *   <li><b>Null caching disabled</b> — prevents null from masking DB errors</li>
 *   <li><b>Resilient CacheErrorHandler</b> — cache failures degrade gracefully,
 *       never propagate to the caller</li>
 * </ul>
 */
@Configuration
@Slf4j
public class RedisConfig implements CachingConfigurer {

    // Cache names used across the application
    public static final String CACHE_PRODUCTS      = "products";
    public static final String CACHE_CATEGORIES    = "categories";
    public static final String CACHE_USER_SESSIONS = "user-sessions";
    public static final String CACHE_WRITE_THROUGH = "write-through";

    @Bean
    public RedisTemplate<String, Object> redisTemplate(RedisConnectionFactory factory) {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(factory);

        GenericJackson2JsonRedisSerializer serializer = jsonSerializer();
        template.setKeySerializer(new StringRedisSerializer());
        template.setHashKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(serializer);
        template.setHashValueSerializer(serializer);
        template.afterPropertiesSet();
        return template;
    }

    @Bean
    public CacheManager cacheManager(RedisConnectionFactory factory) {
        RedisCacheConfiguration defaultConfig = RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofMinutes(5))
            .serializeKeysWith(RedisSerializationContext.SerializationPair.fromSerializer(new StringRedisSerializer()))
            .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(jsonSerializer()))
            .disableCachingNullValues();  // never cache null — masks real DB errors

        // Per-cache TTL overrides — tailor to data staleness tolerance
        Map<String, RedisCacheConfiguration> cacheConfigs = Map.of(
            CACHE_PRODUCTS,      defaultConfig.entryTtl(Duration.ofMinutes(10)),
            CACHE_CATEGORIES,    defaultConfig.entryTtl(Duration.ofHours(1)),
            CACHE_USER_SESSIONS, defaultConfig.entryTtl(Duration.ofMinutes(30)),
            CACHE_WRITE_THROUGH, defaultConfig.entryTtl(Duration.ofMinutes(15))
        );

        return RedisCacheManager.builder(factory)
            .cacheDefaults(defaultConfig)
            .withInitialCacheConfigurations(cacheConfigs)
            .build();
    }

    /**
     * Resilient error handler — log and continue on cache failures.
     *
     * <p>This is critical for production: a Redis outage should degrade performance
     * (all requests go to DB), not take down the service. The cache is an optimization,
     * not a dependency.
     */
    @Override
    public CacheErrorHandler errorHandler() {
        return new CacheErrorHandler() {
            @Override public void handleCacheGetError(RuntimeException e, org.springframework.cache.Cache cache, Object key) {
                log.error("[CACHE_ERROR] GET failed cache={} key={}: {}", cache.getName(), key, e.getMessage());
            }
            @Override public void handleCachePutError(RuntimeException e, org.springframework.cache.Cache cache, Object key, Object value) {
                log.error("[CACHE_ERROR] PUT failed cache={} key={}: {}", cache.getName(), key, e.getMessage());
            }
            @Override public void handleCacheEvictError(RuntimeException e, org.springframework.cache.Cache cache, Object key) {
                log.error("[CACHE_ERROR] EVICT failed cache={} key={}: {}", cache.getName(), key, e.getMessage());
            }
            @Override public void handleCacheClearError(RuntimeException e, org.springframework.cache.Cache cache) {
                log.error("[CACHE_ERROR] CLEAR failed cache={}: {}", cache.getName(), e.getMessage());
            }
        };
    }

    private GenericJackson2JsonRedisSerializer jsonSerializer() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        // Include type info so Jackson can deserialize polymorphic objects from Redis
        mapper.activateDefaultTyping(
            mapper.getPolymorphicTypeValidator(),
            ObjectMapper.DefaultTyping.NON_FINAL,
            JsonTypeInfo.As.PROPERTY
        );
        return new GenericJackson2JsonRedisSerializer(mapper);
    }
}
