package com.example.bettingplatform.config

import org.springframework.cache.CacheManager
import org.springframework.cache.annotation.EnableCaching
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.data.redis.cache.RedisCacheConfiguration
import org.springframework.data.redis.cache.RedisCacheManager
import org.springframework.data.redis.connection.RedisConnectionFactory
import org.springframework.data.redis.core.RedisTemplate
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer
import org.springframework.data.redis.serializer.RedisSerializationContext
import org.springframework.data.redis.serializer.StringRedisSerializer
import java.time.Duration

/**
 * Redis configuration for caching odds and other frequently accessed data.
 *
 * **Why Redis?**
 * - In-memory storage provides sub-millisecond latency
 * - Reduces database load for frequently accessed data (odds are queried thousands of times per second)
 * - Supports automatic expiration (TTL)
 *
 * **Caching Strategy: Cache-Aside (Lazy Loading)**
 * 1. Application checks cache first
 * 2. If cache miss, fetch from database
 * 3. Store in cache with TTL
 * 4. When data is updated, invalidate cache
 *
 * **TTL Strategy**:
 * - Odds: 60 seconds (frequently changing data)
 * - Matches: 5 minutes (less frequently changing)
 * - User data: Not cached (requires strong consistency)
 */
@Configuration
@EnableCaching
class RedisConfig {

    /**
     * Configures RedisTemplate for manual cache operations.
     */
    @Bean
    fun redisTemplate(connectionFactory: RedisConnectionFactory): RedisTemplate<String, Any> {
        val template = RedisTemplate<String, Any>()
        template.connectionFactory = connectionFactory

        // Use String serializer for keys
        template.keySerializer = StringRedisSerializer()
        template.hashKeySerializer = StringRedisSerializer()

        // Use JSON serializer for values
        val jsonSerializer = GenericJackson2JsonRedisSerializer()
        template.valueSerializer = jsonSerializer
        template.hashValueSerializer = jsonSerializer

        return template
    }

    /**
     * Configures Spring Cache Manager with Redis.
     *
     * Default TTL is 60 seconds. Can be overridden per cache.
     */
    @Bean
    fun cacheManager(connectionFactory: RedisConnectionFactory): CacheManager {
        val config = RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofSeconds(60))  // Default TTL: 1 minute
            .serializeKeysWith(
                RedisSerializationContext.SerializationPair.fromSerializer(StringRedisSerializer())
            )
            .serializeValuesWith(
                RedisSerializationContext.SerializationPair.fromSerializer(
                    GenericJackson2JsonRedisSerializer()
                )
            )
            .disableCachingNullValues()  // Don't cache null values

        return RedisCacheManager.builder(connectionFactory)
            .cacheDefaults(config)
            .build()
    }
}
