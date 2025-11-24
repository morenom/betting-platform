package com.example.bettingplatform.config

import org.apache.kafka.clients.admin.NewTopic
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder

/**
 * Kafka configuration for message queues.
 *
 * **Why Kafka?**
 * - High throughput: Can handle millions of messages per second
 * - Durability: Messages are persisted to disk
 * - Scalability: Horizontal scaling with partitions
 * - Replay capability: Can replay messages from any point in time
 *
 * **vs Traditional Message Queues (RabbitMQ, ActiveMQ)**:
 * - Kafka: Log-based, retains all messages, supports replay, better for high throughput
 * - RabbitMQ: Queue-based, messages consumed once, better for routing complexity
 *
 * **Partitioning Strategy**:
 * We partition by userId to ensure ordering of bets from the same user.
 * - All bets from user 123 go to the same partition
 * - Guarantees they are processed in order
 * - Allows parallel processing of different users' bets
 *
 * **Topics**:
 * - bets.placed: New bets awaiting processing
 * - bets.processed: Results of bet processing (accepted/rejected)
 * - odds.updated: Odds changes for real-time updates
 */
@Configuration
class KafkaConfig {

    @Value("\${betting.kafka.topics.bets-placed}")
    private lateinit var betsPlacedTopic: String

    @Value("\${betting.kafka.topics.bets-processed}")
    private lateinit var betsProcessedTopic: String

    @Value("\${betting.kafka.topics.odds-updated}")
    private lateinit var oddsUpdatedTopic: String

    /**
     * Creates Kafka topic for placed bets.
     *
     * Partitions: 3 (allows parallel processing of bets from different users)
     * Replicas: 1 (use 3+ in production for fault tolerance)
     */
    @Bean
    fun betsPlacedTopic(): NewTopic {
        return TopicBuilder.name(betsPlacedTopic)
            .partitions(3)
            .replicas(1)
            .build()
    }

    /**
     * Creates Kafka topic for processed bets.
     */
    @Bean
    fun betsProcessedTopic(): NewTopic {
        return TopicBuilder.name(betsProcessedTopic)
            .partitions(3)
            .replicas(1)
            .build()
    }

    /**
     * Creates Kafka topic for odds updates.
     *
     * Higher partition count for better throughput during popular matches.
     */
    @Bean
    fun oddsUpdatedTopic(): NewTopic {
        return TopicBuilder.name(oddsUpdatedTopic)
            .partitions(5)
            .replicas(1)
            .build()
    }
}
