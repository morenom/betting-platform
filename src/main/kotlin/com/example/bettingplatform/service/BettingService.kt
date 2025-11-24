package com.example.bettingplatform.service

import com.example.bettingplatform.exception.*
import com.example.bettingplatform.model.Bet
import com.example.bettingplatform.model.BetStatus
import com.example.bettingplatform.model.dto.BetPlacedMessage
import com.example.bettingplatform.model.dto.BetStatusResponse
import com.example.bettingplatform.model.dto.PlaceBetRequest
import com.example.bettingplatform.repository.BetRepository
import com.example.bettingplatform.repository.MatchRepository
import com.example.bettingplatform.repository.OddRepository
import com.example.bettingplatform.repository.UserRepository
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.*

/**
 * Service for managing bets with ACID guarantees and concurrency control.
 *
 * **ACID Properties**:
 * - **Atomicity**: All operations in placeBet() succeed or all fail (no partial updates)
 * - **Consistency**: Balance never goes negative, referential integrity maintained
 * - **Isolation**: Concurrent bets don't interfere (optimistic locking prevents lost updates)
 * - **Durability**: Once committed, bet is persisted (survives system failures)
 *
 * **Concurrency Challenge: The "Lost Update" Problem**
 *
 * Scenario WITHOUT locking:
 * ```
 * Time | Thread A (User places bet)     | Thread B (User places bet)
 * -----|--------------------------------|--------------------------------
 * T1   | Read balance = $100            |
 * T2   |                                | Read balance = $100
 * T3   | Validate: 100 >= 50 ✓          |
 * T4   |                                | Validate: 100 >= 60 ✓
 * T5   | Update balance to 50           |
 * T6   |                                | Update balance to 40 (WRONG!)
 * ```
 * Result: User with $100 placed $110 in bets!
 *
 * **Solution 1: Optimistic Locking (Used Here)**
 * - User entity has @Version field
 * - Each update increments version
 * - If Thread B tries to update with old version, OptimisticLockException thrown
 * - Application can retry or reject bet
 * - Best for low-to-medium contention
 *
 * **Solution 2: Pessimistic Locking**
 * - Lock row immediately: SELECT ... FOR UPDATE
 * - Other transactions wait until lock is released
 * - Best for high contention but reduces throughput
 * - See UserRepository.findByIdWithLock()
 *
 * **Asynchronous Processing**:
 * This method creates bet with status=PENDING and publishes to Kafka.
 * A consumer processes the bet asynchronously (validates, deducts balance).
 * Benefits:
 * - Fast API response (doesn't wait for validation)
 * - Better user experience
 * - Decouples bet placement from processing
 * - Enables retry logic and dead letter queues
 */
@Service
class BettingService(
    private val betRepository: BetRepository,
    private val userRepository: UserRepository,
    private val oddRepository: OddRepository,
    private val matchRepository: MatchRepository,
    private val kafkaTemplate: KafkaTemplate<String, BetPlacedMessage>
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    /**
     * Places a bet asynchronously.
     *
     * Flow:
     * 1. Validate request (user exists, odd exists, match allows betting)
     * 2. Create bet with status = PENDING
     * 3. Publish to Kafka
     * 4. Return immediately (don't wait for processing)
     *
     * **Idempotency**:
     * If idempotencyKey is provided and bet already exists, returns existing bet.
     * Prevents duplicate bets if client retries request.
     *
     * **Transaction Boundary**:
     * Only bet creation is transactional. Balance deduction happens in consumer.
     * This allows fast API response while ensuring data consistency.
     */
    @Transactional
    fun placeBetAsync(request: PlaceBetRequest): Bet {
        val idempotencyKey = request.idempotencyKey ?: UUID.randomUUID().toString()

        // Check for duplicate (idempotency)
        val existingBet = betRepository.findByIdempotencyKey(idempotencyKey)
        if (existingBet.isPresent) {
            logger.info("Bet already exists with idempotencyKey: $idempotencyKey")
            return existingBet.get()
        }

        // Validate user exists
        val user = userRepository.findById(request.userId)
            .orElseThrow { ResourceNotFoundException("User not found with id: ${request.userId}") }

        // Validate odd exists and is active
        val odd = oddRepository.findById(request.oddId)
            .orElseThrow { ResourceNotFoundException("Odd not found with id: ${request.oddId}") }

        if (!odd.active) {
            throw OddNotAvailableException("Odd ${odd.id} is not available for betting")
        }

        // Validate match allows betting
        val match = matchRepository.findById(odd.matchId)
            .orElseThrow { ResourceNotFoundException("Match not found with id: ${odd.matchId}") }

        if (!match.isBettingAllowed()) {
            throw BettingNotAllowedException("Betting is not allowed for match ${match.id} (status: ${match.status})")
        }

        // Create bet with PENDING status
        val potentialWin = odd.calculatePotentialWin(request.amount)
        val bet = Bet(
            userId = user.id,
            oddId = odd.id,
            amount = request.amount,
            oddValue = odd.value,
            potentialWin = potentialWin,
            status = BetStatus.PENDING,
            idempotencyKey = idempotencyKey
        )

        val savedBet = betRepository.save(bet)
        logger.info("Bet created with id ${savedBet.id} and status PENDING")

        // Publish to Kafka for async processing
        // Key = userId for partitioning (ensures ordering per user)
        val message = BetPlacedMessage(
            betId = savedBet.id,
            userId = savedBet.userId,
            oddId = savedBet.oddId,
            amount = savedBet.amount,
            idempotencyKey = savedBet.idempotencyKey
        )

        kafkaTemplate.send("bets.placed", user.id.toString(), message)
            .whenComplete { result, ex ->
                if (ex != null) {
                    logger.error("Failed to publish bet to Kafka", ex)
                } else {
                    logger.info("Published bet ${savedBet.id} to Kafka topic bets.placed")
                }
            }

        return savedBet
    }

    /**
     * Gets bet status by ID.
     */
    @Transactional(readOnly = true)
    fun getBetStatus(betId: Long): BetStatusResponse {
        val bet = betRepository.findById(betId)
            .orElseThrow { ResourceNotFoundException("Bet not found with id: $betId") }

        return bet.toStatusResponse()
    }

    /**
     * Gets all bets for a user.
     */
    @Transactional(readOnly = true)
    fun getUserBets(userId: Long): List<BetStatusResponse> {
        return betRepository.findByUserId(userId)
            .map { it.toStatusResponse() }
    }

    private fun Bet.toStatusResponse() = BetStatusResponse(
        betId = id,
        status = status,
        amount = amount,
        oddValue = oddValue,
        potentialWin = potentialWin,
        placedAt = placedAt,
        processedAt = processedAt,
        rejectionReason = rejectionReason
    )
}
