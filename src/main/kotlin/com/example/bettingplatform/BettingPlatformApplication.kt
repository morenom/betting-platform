package com.example.bettingplatform

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.cache.annotation.EnableCaching
import org.springframework.data.jpa.repository.config.EnableJpaAuditing
import org.springframework.kafka.annotation.EnableKafka

/**
 * Main Spring Boot application class for the Betting Platform.
 *
 * A comprehensive implementation addressing key technical challenges
 * in sports betting platforms:
 * - Real-time odds engine with Redis caching
 * - ACID transactions for concurrent betting
 * - Asynchronous processing with Kafka
 * - Rate limiting and circuit breakers
 * - API versioning
 * - Concurrency control
 * - Observability and monitoring
 *
 * @see <a href="https://github.com/yourusername/betting-platform">Documentation</a>
 */
@SpringBootApplication
@EnableCaching
@EnableKafka
@EnableJpaAuditing
class BettingPlatformApplication

fun main(args: Array<String>) {
    runApplication<BettingPlatformApplication>(*args)
}
