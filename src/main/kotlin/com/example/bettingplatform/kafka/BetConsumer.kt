package com.example.bettingplatform.kafka

import com.example.bettingplatform.model.dto.BetPlacedMessage
import com.example.bettingplatform.model.dto.BetProcessedMessage
import com.example.bettingplatform.repository.BetRepository
import com.example.bettingplatform.repository.UserRepository
import jakarta.persistence.OptimisticLockException
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional

/**
 * Kafka consumer for processing placed bets.
 *
 * **Why Asynchronous Processing?**
 * - Fast API response: User gets immediate confirmation (bet is PENDING)
 * - Non-blocking: API server doesn't wait for balance validation/deduction
 * - Scalability: Can scale consumers independently from API servers
 * - Reliability: Failed bets can be retried or sent to Dead Letter Queue
 *
 * **Producer-Consumer Pattern**:
 * 1. API receives bet request
 * 2. Producer publishes message to Kafka topic
 * 3. Kafka stores message durably (survives consumer failures)
 * 4. Consumer processes message (validates, deducts balance, updates bet status)
 * 5. Consumer publishes result to another topic
 *
 * **Kafka vs Traditional Queues (RabbitMQ, ActiveMQ)**:
 * - Kafka: Log-based, messages retained even after consumption, can replay
 * - Traditional: Queue-based, message consumed once and deleted
 * - Kafka better for: High throughput, event sourcing, audit logs
 * - RabbitMQ better for: Complex routing, request-reply patterns
 *
 * **Idempotency**:
 * Consumer must be idempotent (processing same message twice has same effect as once).
 * We use idempotencyKey to check if bet was already processed.
 *
 * **Partitioning**:
 * Messages partitioned by userId ensures:
 * - All bets from same user go to same partition
 * - Processed in order
 * - Different users' bets processed in parallel
 *
 * **Error Handling**:
 * - Validation errors: Bet rejected, user notified
 * - Transient errors (DB down): Message not acknowledged, reprocessed
 * - Permanent errors (corrupt message): Send to DLQ (Dead Letter Queue)
 *
 * **Manual Acknowledgment**:
 * Using AckMode.MANUAL to control when message is marked as consumed.
 * - Process message
 * - If success: acknowledge (remove from queue)
 * - If failure: don't acknowledge (will be redelivered)
 */
@Component
class BetConsumer(
    private val betRepository: BetRepository,
    private val userRepository: UserRepository,
    private val kafkaTemplate: KafkaTemplate<String, BetProcessedMessage>
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    companion object {
        const val MAX_RETRIES = 3
    }

    /**
     * Consumes bet placement messages and processes them.
     *
     * **@KafkaListener**:
     * - topics: Which topic to consume from
     * - groupId: Consumer group (multiple instances share load)
     * - containerFactory: Configuration for listener container
     *
     * **Concurrency**:
     * Multiple consumer threads can process messages in parallel.
     * Each partition is consumed by exactly one thread in the group.
     *
     * **Transaction**:
     * All operations (balance deduction, bet update, result publishing) happen atomically.
     * If any step fails, entire transaction rolls back.
     */
    @KafkaListener(
        topics = ["bets.placed"],
        groupId = "bet-processor-group"
    )
    @Transactional
    fun processBet(message: BetPlacedMessage, acknowledgment: Acknowledgment) {
        logger.info("Processing bet: {}", message)

        try {
            // Check idempotency: has this bet already been processed?
            val bet = betRepository.findByIdempotencyKey(message.idempotencyKey)
                .orElseThrow {
                    logger.error("Bet not found with idempotencyKey: ${message.idempotencyKey}")
                    IllegalStateException("Bet not found")
                }

            // If already processed, skip (idempotency)
            if (bet.status != com.example.bettingplatform.model.BetStatus.PENDING) {
                logger.info("Bet ${bet.id} already processed (status: ${bet.status}). Skipping.")
                acknowledgment.acknowledge()
                return
            }

            // Fetch user with optimistic locking
            // If another bet from this user is being processed, OptimisticLockException will be thrown
            val user = userRepository.findById(message.userId)
                .orElseThrow {
                    logger.error("User not found: ${message.userId}")
                    IllegalStateException("User not found")
                }

            try {
                // Validate and deduct balance
                // This can throw IllegalArgumentException if insufficient funds
                user.deductBalance(message.amount)
                userRepository.save(user)

                // Mark bet as accepted
                bet.accept()
                betRepository.save(bet)

                logger.info("Bet ${bet.id} accepted. User ${user.id} balance: ${user.balance}")

                // Publish success message
                val processedMessage = BetProcessedMessage(
                    betId = bet.id,
                    userId = user.id,
                    status = bet.status
                )
                kafkaTemplate.send("bets.processed", user.id.toString(), processedMessage)

            } catch (e: IllegalArgumentException) {
                // Insufficient funds or validation error
                logger.warn("Bet ${bet.id} rejected: ${e.message}")
                bet.reject(e.message ?: "Validation failed")
                betRepository.save(bet)

                // Publish rejection message
                val processedMessage = BetProcessedMessage(
                    betId = bet.id,
                    userId = user.id,
                    status = bet.status,
                    rejectionReason = e.message
                )
                kafkaTemplate.send("bets.processed", user.id.toString(), processedMessage)
            }

            // Acknowledge message (remove from queue)
            acknowledgment.acknowledge()

        } catch (e: OptimisticLockException) {
            // Another transaction modified the user concurrently
            // Don't acknowledge - message will be redelivered and retried
            logger.warn("Optimistic lock exception for bet ${message.betId}. Will retry.", e)
            // Don't call acknowledgment.acknowledge() - message will be reprocessed

        } catch (e: Exception) {
            // Unexpected error
            logger.error("Error processing bet ${message.betId}", e)
            // Don't acknowledge - message will be redelivered
            // Consider implementing retry count and DLQ
        }
    }

    /**
     * Consumes bet processed messages (for logging/monitoring).
     * In a real system, this could:
     * - Send push notifications to user
     * - Update real-time dashboard
     * - Log to analytics system
     */
    @KafkaListener(
        topics = ["bets.processed"],
        groupId = "bet-notification-group"
    )
    fun handleBetProcessed(message: BetProcessedMessage, acknowledgment: Acknowledgment) {
        logger.info("Bet processed: betId=${message.betId}, status=${message.status}")
        // TODO: Send notification to user
        // TODO: Update real-time dashboard
        acknowledgment.acknowledge()
    }
}
