package com.example.bettingplatform.service

import com.example.bettingplatform.exception.ResourceNotFoundException
import com.example.bettingplatform.model.Odd
import com.example.bettingplatform.model.dto.OddResponse
import com.example.bettingplatform.model.dto.OddUpdatedMessage
import com.example.bettingplatform.repository.OddRepository
import org.slf4j.LoggerFactory
import org.springframework.cache.annotation.CacheEvict
import org.springframework.cache.annotation.Cacheable
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.math.BigDecimal

/**
 * Service for managing odds with Redis caching.
 *
 * **Caching Strategy: Cache-Aside Pattern**
 *
 * Read Flow:
 * 1. Check cache (@Cacheable)
 * 2. If cache hit: return cached value
 * 3. If cache miss: fetch from database, store in cache, return
 *
 * Write Flow:
 * 1. Update database
 * 2. Invalidate cache (@CacheEvict)
 * 3. Next read will repopulate cache
 *
 * **Why Cache-Aside?**
 * - Simple to implement and understand
 * - Cache failures don't break the application (fallback to database)
 * - Natural cache warming (only cache what's actually used)
 *
 * **Alternative: Write-Through**
 * - Update cache and database simultaneously
 * - Pro: Cache always consistent
 * - Con: More complex, cache failures break writes
 *
 * **TTL Consideration**:
 * - Odds change frequently during matches
 * - TTL = 60 seconds balances freshness vs load
 * - Could use shorter TTL (10s) for live matches
 *
 * **Cache Invalidation**:
 * - Explicit invalidation on odds update
 * - Publishes Kafka message for other services/instances to invalidate their cache
 */
@Service
class OddsService(
    private val oddRepository: OddRepository,
    private val kafkaTemplate: KafkaTemplate<String, OddUpdatedMessage>
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    /**
     * Gets all odds for a match (with caching).
     *
     * Cache key: "odds:match:{matchId}"
     * TTL: 60 seconds (configured in RedisConfig)
     *
     * Why cache here?
     * - Odds are read-heavy (thousands of queries per second during popular matches)
     * - Database would become bottleneck without cache
     * - Odds don't need real-time consistency (60s staleness acceptable)
     */
    @Cacheable(value = ["odds"], key = "'match:' + #matchId")
    @Transactional(readOnly = true)
    fun getOddsByMatchId(matchId: Long): List<OddResponse> {
        logger.debug("Cache miss - fetching odds for match {} from database", matchId)
        return oddRepository.findByMatchIdAndActiveTrue(matchId)
            .map { it.toResponse() }
    }

    /**
     * Gets a specific odd by ID (with caching).
     */
    @Cacheable(value = ["odds"], key = "'id:' + #oddId")
    @Transactional(readOnly = true)
    fun getOddById(oddId: Long): OddResponse {
        val odd = oddRepository.findById(oddId)
            .orElseThrow { ResourceNotFoundException("Odd not found with id: $oddId") }
        return odd.toResponse()
    }

    /**
     * Updates odd value and invalidates cache.
     *
     * **Cache Invalidation**:
     * - @CacheEvict removes entries from cache
     * - allEntries=true: clears entire cache (safer but less efficient)
     * - Could be more granular: only evict specific matchId
     *
     * **Kafka Message**:
     * - Notifies other instances/services of odd change
     * - They can invalidate their own caches
     * - Enables distributed cache invalidation
     *
     * **Transaction**:
     * - Ensures database update and cache eviction happen atomically
     * - If database update fails, cache eviction is rolled back
     */
    @CacheEvict(value = ["odds"], allEntries = true)
    @Transactional
    fun updateOddValue(oddId: Long, newValue: BigDecimal): OddResponse {
        logger.info("Updating odd {} to value {}", oddId, newValue)

        val odd = oddRepository.findById(oddId)
            .orElseThrow { ResourceNotFoundException("Odd not found with id: $oddId") }

        val oldValue = odd.value
        odd.updateValue(newValue)
        val savedOdd = oddRepository.save(odd)

        // Publish Kafka message for odd update
        val message = OddUpdatedMessage(
            oddId = savedOdd.id,
            matchId = savedOdd.matchId,
            market = savedOdd.market,
            oldValue = oldValue,
            newValue = newValue
        )
        kafkaTemplate.send("odds.updated", savedOdd.matchId.toString(), message)

        logger.info("Odd updated and cache invalidated. Published Kafka message.")
        return savedOdd.toResponse()
    }

    private fun Odd.toResponse() = OddResponse(
        id = id,
        matchId = matchId,
        market = market,
        value = value,
        active = active,
        lastUpdated = lastUpdated
    )
}
