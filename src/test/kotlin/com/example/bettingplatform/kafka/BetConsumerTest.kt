package com.example.bettingplatform.kafka

import com.example.bettingplatform.model.Bet
import com.example.bettingplatform.model.BetStatus
import com.example.bettingplatform.model.User
import com.example.bettingplatform.model.dto.BetPlacedMessage
import com.example.bettingplatform.model.dto.BetProcessedMessage
import com.example.bettingplatform.repository.BetRepository
import com.example.bettingplatform.repository.UserRepository
import io.mockk.*
import jakarta.persistence.OptimisticLockException
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.Acknowledgment
import org.springframework.kafka.support.SendResult
import java.math.BigDecimal
import java.util.*
import java.util.concurrent.CompletableFuture

/**
 * Unit tests for BetConsumer.
 *
 * These tests verify the asynchronous bet processing logic including:
 * - Successful bet processing with balance deduction
 * - Bet rejection due to insufficient funds
 * - Idempotency (duplicate message handling)
 * - Concurrency handling (optimistic locking)
 * - Error scenarios and retry logic
 *
 * **Testing Strategy**:
 * - Use MockK to mock repositories, Kafka, and acknowledgment
 * - Verify state transitions (PENDING → ACCEPTED/REJECTED)
 * - Verify Kafka message publishing
 * - Verify acknowledgment behavior (manual control)
 * - Test exception handling (OptimisticLockException)
 *
 * **Key Scenarios Covered**:
 * 1. Successful processing (sufficient balance)
 * 2. Rejection (insufficient funds)
 * 3. Idempotency (already processed bet)
 * 4. User not found
 * 5. Optimistic lock exception (concurrent processing)
 * 6. Bet processed message handling
 */
class BetConsumerTest {

    // Mocked dependencies
    private lateinit var betRepository: BetRepository
    private lateinit var userRepository: UserRepository
    private lateinit var kafkaTemplate: KafkaTemplate<String, BetProcessedMessage>
    private lateinit var acknowledgment: Acknowledgment

    // Consumer under test
    private lateinit var betConsumer: BetConsumer

    @BeforeEach
    fun setup() {
        // Initialize all mocks
        betRepository = mockk()
        userRepository = mockk()
        kafkaTemplate = mockk()
        acknowledgment = mockk(relaxed = true) // Relaxed mock for acknowledgment

        // Create consumer with mocked dependencies
        betConsumer = BetConsumer(
            betRepository = betRepository,
            userRepository = userRepository,
            kafkaTemplate = kafkaTemplate
        )
    }

    @AfterEach
    fun tearDown() {
        // Clear all mocks after each test
        clearAllMocks()
    }

    /**
     * Test successful bet processing with sufficient balance.
     *
     * **Given**: User has sufficient balance and bet is PENDING
     * **When**: processBet is called
     * **Then**: Balance is deducted, bet is accepted, Kafka message published, message acknowledged
     */
    @Test
    fun `processBet_sufficientBalance_acceptsBetAndPublishes`() {
        // Arrange
        val userId = 1L
        val betId = 100L
        val amount = BigDecimal("50.00")
        val initialBalance = BigDecimal("100.00")

        val message = BetPlacedMessage(
            betId = betId,
            userId = userId,
            oddId = 200L,
            amount = amount,
            idempotencyKey = "test-key-123"
        )

        val bet = Bet(
            id = betId,
            userId = userId,
            oddId = 200L,
            amount = amount,
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("125.00"),
            status = BetStatus.PENDING,
            idempotencyKey = "test-key-123"
        )

        val user = User(
            id = userId,
            username = "testuser",
            email = "test@example.com",
            balance = initialBalance,
            version = 0
        )

        // Mock repository responses
        every { betRepository.findByIdempotencyKey("test-key-123") } returns Optional.of(bet)
        every { userRepository.findById(userId) } returns Optional.of(user)
        every { userRepository.save(any()) } returns user
        every { betRepository.save(any()) } answers { firstArg() }

        // Mock Kafka send
        val kafkaFuture = CompletableFuture<SendResult<String, BetProcessedMessage>>()
        kafkaFuture.complete(mockk(relaxed = true))
        every { kafkaTemplate.send(any<String>(), any<String>(), any()) } returns kafkaFuture

        // Act
        betConsumer.processBet(message, acknowledgment)

        // Assert
        // Verify balance was deducted
        assertEquals(BigDecimal("50.00"), user.balance)

        // Verify bet status changed to ACCEPTED
        assertEquals(BetStatus.ACCEPTED, bet.status)
        assertNotNull(bet.processedAt)

        // Verify repositories were called
        verify(exactly = 1) { betRepository.findByIdempotencyKey("test-key-123") }
        verify(exactly = 1) { userRepository.findById(userId) }
        verify(exactly = 1) { userRepository.save(user) }
        verify(exactly = 1) { betRepository.save(bet) }

        // Verify Kafka message was published
        verify(exactly = 1) {
            kafkaTemplate.send(
                "bets.processed",
                userId.toString(),
                match {
                    it.betId == betId &&
                    it.userId == userId &&
                    it.status == BetStatus.ACCEPTED &&
                    it.rejectionReason == null
                }
            )
        }

        // Verify message was acknowledged (removed from queue)
        verify(exactly = 1) { acknowledgment.acknowledge() }
    }

    /**
     * Test bet rejection due to insufficient funds.
     *
     * **Given**: User has insufficient balance
     * **When**: processBet is called
     * **Then**: Bet is rejected with reason, Kafka message published, message acknowledged
     */
    @Test
    fun `processBet_insufficientFunds_rejectsBetAndPublishes`() {
        // Arrange
        val userId = 1L
        val betId = 100L
        val amount = BigDecimal("150.00") // More than user has!
        val initialBalance = BigDecimal("100.00")

        val message = BetPlacedMessage(
            betId = betId,
            userId = userId,
            oddId = 200L,
            amount = amount,
            idempotencyKey = "test-key-123"
        )

        val bet = Bet(
            id = betId,
            userId = userId,
            oddId = 200L,
            amount = amount,
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("375.00"),
            status = BetStatus.PENDING,
            idempotencyKey = "test-key-123"
        )

        val user = User(
            id = userId,
            username = "testuser",
            email = "test@example.com",
            balance = initialBalance
        )

        // Mock repository responses
        every { betRepository.findByIdempotencyKey("test-key-123") } returns Optional.of(bet)
        every { userRepository.findById(userId) } returns Optional.of(user)
        every { betRepository.save(any()) } answers { firstArg() }

        // Mock Kafka send
        val kafkaFuture = CompletableFuture<SendResult<String, BetProcessedMessage>>()
        kafkaFuture.complete(mockk(relaxed = true))
        every { kafkaTemplate.send(any<String>(), any<String>(), any()) } returns kafkaFuture

        // Act
        betConsumer.processBet(message, acknowledgment)

        // Assert
        // Verify balance was NOT deducted
        assertEquals(initialBalance, user.balance)

        // Verify bet status changed to REJECTED
        assertEquals(BetStatus.REJECTED, bet.status)
        assertNotNull(bet.rejectionReason)
        assertTrue(bet.rejectionReason!!.contains("Insufficient balance"))
        assertNotNull(bet.processedAt)

        // Verify repositories were called
        verify(exactly = 1) { betRepository.findByIdempotencyKey("test-key-123") }
        verify(exactly = 1) { userRepository.findById(userId) }
        verify(exactly = 0) { userRepository.save(any()) } // User NOT saved (no balance change)
        verify(exactly = 1) { betRepository.save(bet) } // Bet saved with REJECTED status

        // Verify Kafka rejection message was published
        verify(exactly = 1) {
            kafkaTemplate.send(
                "bets.processed",
                userId.toString(),
                match {
                    it.betId == betId &&
                    it.userId == userId &&
                    it.status == BetStatus.REJECTED &&
                    it.rejectionReason != null &&
                    it.rejectionReason!!.contains("Insufficient balance")
                }
            )
        }

        // Verify message was acknowledged (removed from queue even if rejected)
        verify(exactly = 1) { acknowledgment.acknowledge() }
    }

    /**
     * Test idempotency - already processed bet is skipped.
     *
     * **Given**: Bet has already been processed (status != PENDING)
     * **When**: processBet is called again
     * **Then**: Processing is skipped, message acknowledged, no changes made
     */
    @Test
    fun `processBet_alreadyProcessed_skipsProcessing`() {
        // Arrange
        val message = BetPlacedMessage(
            betId = 100L,
            userId = 1L,
            oddId = 200L,
            amount = BigDecimal("50.00"),
            idempotencyKey = "duplicate-key"
        )

        val alreadyProcessedBet = Bet(
            id = 100L,
            userId = 1L,
            oddId = 200L,
            amount = BigDecimal("50.00"),
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("125.00"),
            status = BetStatus.ACCEPTED, // Already processed!
            idempotencyKey = "duplicate-key"
        )

        every { betRepository.findByIdempotencyKey("duplicate-key") } returns Optional.of(alreadyProcessedBet)

        // Act
        betConsumer.processBet(message, acknowledgment)

        // Assert
        // Verify only idempotency check was performed
        verify(exactly = 1) { betRepository.findByIdempotencyKey("duplicate-key") }

        // Verify NO further processing occurred
        verify(exactly = 0) { userRepository.findById(any()) }
        verify(exactly = 0) { userRepository.save(any()) }
        verify(exactly = 0) { betRepository.save(any()) }
        verify(exactly = 0) { kafkaTemplate.send(any<String>(), any<String>(), any()) }

        // Verify message was acknowledged (idempotent operation successful)
        verify(exactly = 1) { acknowledgment.acknowledge() }
    }

    /**
     * Test error handling when user is not found.
     *
     * **Given**: User ID does not exist in database
     * **When**: processBet is called
     * **Then**: Exception is thrown, message is NOT acknowledged (will be retried)
     */
    @Test
    fun `processBet_userNotFound_doesNotAcknowledge`() {
        // Arrange
        val message = BetPlacedMessage(
            betId = 100L,
            userId = 999L, // Non-existent user
            oddId = 200L,
            amount = BigDecimal("50.00"),
            idempotencyKey = "test-key-123"
        )

        val bet = Bet(
            id = 100L,
            userId = 999L,
            oddId = 200L,
            amount = BigDecimal("50.00"),
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("125.00"),
            status = BetStatus.PENDING,
            idempotencyKey = "test-key-123"
        )

        every { betRepository.findByIdempotencyKey("test-key-123") } returns Optional.of(bet)
        every { userRepository.findById(999L) } returns Optional.empty()

        // Act
        betConsumer.processBet(message, acknowledgment)

        // Assert
        // Verify error was caught (no exception propagated)
        verify(exactly = 1) { betRepository.findByIdempotencyKey("test-key-123") }
        verify(exactly = 1) { userRepository.findById(999L) }

        // Verify NO bet update or Kafka message
        verify(exactly = 0) { betRepository.save(any()) }
        verify(exactly = 0) { kafkaTemplate.send(any<String>(), any<String>(), any()) }

        // IMPORTANT: Message NOT acknowledged (will be redelivered and retried)
        verify(exactly = 0) { acknowledgment.acknowledge() }
    }

    /**
     * Test optimistic locking exception handling.
     *
     * **Given**: Concurrent bet processing causes OptimisticLockException
     * **When**: processBet is called
     * **Then**: Exception is caught, message is NOT acknowledged (will be retried)
     *
     * **Scenario**: Two bets from same user processed simultaneously.
     * One will succeed, the other gets OptimisticLockException and retries.
     */
    @Test
    fun `processBet_optimisticLockException_doesNotAcknowledge`() {
        // Arrange
        val userId = 1L
        val betId = 100L
        val amount = BigDecimal("50.00")

        val message = BetPlacedMessage(
            betId = betId,
            userId = userId,
            oddId = 200L,
            amount = amount,
            idempotencyKey = "test-key-123"
        )

        val bet = Bet(
            id = betId,
            userId = userId,
            oddId = 200L,
            amount = amount,
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("125.00"),
            status = BetStatus.PENDING,
            idempotencyKey = "test-key-123"
        )

        val user = User(
            id = userId,
            username = "testuser",
            email = "test@example.com",
            balance = BigDecimal("100.00"),
            version = 0
        )

        every { betRepository.findByIdempotencyKey("test-key-123") } returns Optional.of(bet)
        every { userRepository.findById(userId) } returns Optional.of(user)

        // Simulate OptimisticLockException when saving user
        // This happens when another transaction modified the user concurrently
        every { userRepository.save(any()) } throws OptimisticLockException("Version conflict")

        // Act
        betConsumer.processBet(message, acknowledgment)

        // Assert
        // Verify processing was attempted
        verify(exactly = 1) { betRepository.findByIdempotencyKey("test-key-123") }
        verify(exactly = 1) { userRepository.findById(userId) }
        verify(exactly = 1) { userRepository.save(any()) }

        // Verify NO bet status update or Kafka message (transaction rolled back)
        verify(exactly = 0) { betRepository.save(any()) }
        verify(exactly = 0) { kafkaTemplate.send(any<String>(), any<String>(), any()) }

        // IMPORTANT: Message NOT acknowledged (will be redelivered and retried)
        verify(exactly = 0) { acknowledgment.acknowledge() }
    }

    /**
     * Test bet processed message handling (notification consumer).
     *
     * **Given**: Bet has been processed
     * **When**: handleBetProcessed is called
     * **Then**: Message is logged and acknowledged
     *
     * **Note**: This is a simple logging consumer. In production, this would
     * send notifications, update dashboards, etc.
     */
    @Test
    fun `handleBetProcessed_success_logsMessage`() {
        // Arrange
        val message = BetProcessedMessage(
            betId = 100L,
            userId = 1L,
            status = BetStatus.ACCEPTED,
            rejectionReason = null
        )

        // Act
        betConsumer.handleBetProcessed(message, acknowledgment)

        // Assert
        // Verify message was acknowledged (simple logging, always succeeds)
        verify(exactly = 1) { acknowledgment.acknowledge() }

        // In this simple test, we just verify it doesn't crash
        // In production, we'd verify notification service was called
    }
}
