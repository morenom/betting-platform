package com.example.bettingplatform.service

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.math.BigDecimal
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

/**
 * Simulated external odds provider service.
 *
 * **Purpose**: Demonstrates Circuit Breaker pattern with an unreliable external dependency.
 *
 * This service simulates a third-party API that provides odds data. In real scenarios,
 * this could be:
 * - Betfair API
 * - Odds aggregator service
 * - Sports data provider
 *
 * **Why Circuit Breaker?**
 * - External services can fail or be slow
 * - Without circuit breaker: cascading failures, thread exhaustion, slow responses
 * - With circuit breaker: fast failures, system protection, graceful degradation
 *
 * **Circuit Breaker States**:
 * 1. CLOSED: Normal operation, requests go through
 * 2. OPEN: Too many failures detected, requests fail immediately (no call to external service)
 * 3. HALF_OPEN: After wait duration, allow test requests to check if service recovered
 *
 * **Configuration** (see application.yml):
 * - Failure rate threshold: 50% (if 50% of requests fail, open circuit)
 * - Wait duration in open state: 10 seconds
 * - Permitted calls in half-open: 3
 * - Sliding window size: 10 calls
 *
 * **Simulation**:
 * - First 5 calls: succeed
 * - Next calls: 70% failure rate (simulates service degradation)
 * - Demonstrates circuit opening after threshold reached
 */
@Service
class ExternalOddsProviderService {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val callCount = AtomicInteger(0)

    companion object {
        private const val CIRCUIT_BREAKER_NAME = "oddsProvider"
        private const val SUCCESS_THRESHOLD = 5 // First N calls succeed
        private const val FAILURE_PROBABILITY = 0.7 // 70% failure rate after threshold
    }

    /**
     * Fetches odds from external provider with circuit breaker protection.
     *
     * **Circuit Breaker Flow**:
     * 1. Request arrives
     * 2. Circuit breaker checks state
     * 3. If CLOSED: call fetchOddsFromExternalApi()
     * 4. If call fails and threshold reached: transition to OPEN
     * 5. If OPEN: immediately return fallback without calling external API
     * 6. After wait duration: transition to HALF_OPEN, allow test calls
     * 7. If test calls succeed: back to CLOSED
     * 8. If test calls fail: back to OPEN
     *
     * **Fallback Behavior**:
     * When circuit is open or call fails, use fallback method that:
     * - Returns cached odds (simulated)
     * - Returns default/safe values
     * - Logs the degradation for monitoring
     *
     * @param matchId Match ID to fetch odds for
     * @return BigDecimal odd value
     * @throws ServiceDegradedException when external service is unavailable (caught by fallback)
     */
    @CircuitBreaker(name = CIRCUIT_BREAKER_NAME, fallbackMethod = "fetchOddsFallback")
    fun fetchOddsFromProvider(matchId: Long): BigDecimal {
        val currentCall = callCount.incrementAndGet()
        logger.info("Fetching odds from external provider for match {} (call #{})", matchId, currentCall)

        // Simulate service behavior
        if (currentCall <= SUCCESS_THRESHOLD) {
            // First calls succeed (simulate healthy service)
            val odds = BigDecimal("2.${Random.nextInt(10, 99)}")
            logger.info("External provider returned odds: {} for match {}", odds, matchId)
            return odds
        } else {
            // After threshold, service degrades with high failure rate
            if (Random.nextDouble() < FAILURE_PROBABILITY) {
                logger.error("External odds provider failed for match {} (simulated failure)", matchId)
                throw ServiceDegradedException("External odds provider is unavailable")
            } else {
                val odds = BigDecimal("2.${Random.nextInt(10, 99)}")
                logger.info("External provider returned odds: {} for match {}", odds, matchId)
                return odds
            }
        }
    }

    /**
     * Fallback method when circuit breaker is OPEN or external call fails.
     *
     * **Fallback Strategies**:
     * 1. Return cached data (simulated here with default value)
     * 2. Return degraded/default response
     * 3. Return data from secondary provider
     * 4. Return last known good value
     *
     * **Important**: Fallback must have same signature + Throwable parameter
     *
     * @param matchId Match ID
     * @param throwable Exception that triggered fallback
     * @return BigDecimal fallback odd value
     */
    private fun fetchOddsFallback(matchId: Long, throwable: Throwable): BigDecimal {
        logger.warn(
            "Circuit breaker activated for match {}. Using fallback. Reason: {}",
            matchId,
            throwable.message
        )

        // In production, this could:
        // - Fetch from Redis cache
        // - Return last known value from database
        // - Use secondary provider
        // - Return conservative default

        val fallbackOdds = BigDecimal("2.00") // Conservative default
        logger.info("Returning fallback odds: {} for match {}", fallbackOdds, matchId)
        return fallbackOdds
    }

    /**
     * Resets the call counter (for testing/demo purposes).
     */
    fun resetCallCounter() {
        callCount.set(0)
        logger.info("External provider call counter reset")
    }

    /**
     * Gets current call count (for testing/demo purposes).
     */
    fun getCallCount(): Int = callCount.get()
}

/**
 * Exception thrown when external service is degraded or unavailable.
 */
class ServiceDegradedException(message: String) : RuntimeException(message)
