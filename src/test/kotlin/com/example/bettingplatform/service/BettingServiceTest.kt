package com.example.bettingplatform.service

import com.example.bettingplatform.exception.*
import com.example.bettingplatform.model.*
import com.example.bettingplatform.model.dto.BetPlacedMessage
import com.example.bettingplatform.model.dto.PlaceBetRequest
import com.example.bettingplatform.repository.BetRepository
import com.example.bettingplatform.repository.MatchRepository
import com.example.bettingplatform.repository.OddRepository
import com.example.bettingplatform.repository.UserRepository
import io.mockk.*
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import java.math.BigDecimal
import java.time.LocalDateTime
import java.util.*
import java.util.concurrent.CompletableFuture

/**
 * Unit tests for BettingService.
 *
 * These tests verify the core business logic of bet placement with ACID guarantees,
 * including validation, idempotency, and asynchronous processing via Kafka.
 *
 * **Testing Strategy**:
 * - Use MockK to mock all dependencies (repositories, Kafka)
 * - Test both happy paths and error scenarios
 * - Verify proper exception handling
 * - Ensure Kafka messages are published correctly
 * - Test idempotency to prevent duplicate bets
 *
 * **Key Scenarios Covered**:
 * 1. Successful bet placement
 * 2. Idempotency (duplicate requests)
 * 3. Validation failures (user not found, odd not found, etc.)
 * 4. Business rule violations (inactive odd, betting not allowed)
 * 5. Bet status retrieval
 */
class BettingServiceTest {

    // Mocked dependencies
    private lateinit var betRepository: BetRepository
    private lateinit var userRepository: UserRepository
    private lateinit var oddRepository: OddRepository
    private lateinit var matchRepository: MatchRepository
    private lateinit var kafkaTemplate: KafkaTemplate<String, BetPlacedMessage>

    // Service under test
    private lateinit var bettingService: BettingService

    @BeforeEach
    fun setup() {
        // Initialize all mocks
        betRepository = mockk()
        userRepository = mockk()
        oddRepository = mockk()
        matchRepository = mockk()
        kafkaTemplate = mockk()

        // Create service with mocked dependencies
        bettingService = BettingService(
            betRepository = betRepository,
            userRepository = userRepository,
            oddRepository = oddRepository,
            matchRepository = matchRepository,
            kafkaTemplate = kafkaTemplate
        )
    }

    @AfterEach
    fun tearDown() {
        // Clear all mocks after each test
        clearAllMocks()
    }

    /**
     * Test successful bet placement with all validations passing.
     *
     * **Given**: Valid user, odd, and match exist
     * **When**: placeBetAsync is called
     * **Then**: Bet is created with PENDING status and Kafka message is sent
     */
    @Test
    fun `placeBetAsync_success_createsBetAndPublishesToKafka`() {
        // Arrange
        val userId = 1L
        val oddId = 100L
        val matchId = 10L
        val amount = BigDecimal("50.00")
        val oddValue = BigDecimal("2.50")
        val potentialWin = BigDecimal("125.00")

        val request = PlaceBetRequest(
            userId = userId,
            oddId = oddId,
            amount = amount,
            idempotencyKey = "test-key-123"
        )

        val user = User(
            id = userId,
            username = "testuser",
            email = "test@example.com",
            balance = BigDecimal("100.00")
        )

        val odd = Odd(
            id = oddId,
            matchId = matchId,
            market = MarketType.HOME_WIN,
            value = oddValue,
            active = true
        )

        val match = Match(
            id = matchId,
            homeTeam = "Team A",
            awayTeam = "Team B",
            startTime = LocalDateTime.now().plusHours(2),
            status = MatchStatus.SCHEDULED
        )

        val savedBet = Bet(
            id = 1L,
            userId = userId,
            oddId = oddId,
            amount = amount,
            oddValue = oddValue,
            potentialWin = potentialWin,
            status = BetStatus.PENDING,
            idempotencyKey = "test-key-123"
        )

        // Mock repository responses
        every { betRepository.findByIdempotencyKey("test-key-123") } returns Optional.empty()
        every { userRepository.findById(userId) } returns Optional.of(user)
        every { oddRepository.findById(oddId) } returns Optional.of(odd)
        every { matchRepository.findById(matchId) } returns Optional.of(match)
        every { betRepository.save(any()) } returns savedBet

        // Mock Kafka send - return a completed future
        val kafkaFuture = CompletableFuture<SendResult<String, BetPlacedMessage>>()
        kafkaFuture.complete(mockk(relaxed = true))
        every { kafkaTemplate.send(any<String>(), any<String>(), any()) } returns kafkaFuture

        // Act
        val result = bettingService.placeBetAsync(request)

        // Assert
        assertNotNull(result)
        assertEquals(1L, result.id)
        assertEquals(BetStatus.PENDING, result.status)
        assertEquals(amount, result.amount)
        assertEquals(oddValue, result.oddValue)
        assertEquals(potentialWin, result.potentialWin)

        // Verify all interactions
        verify(exactly = 1) { betRepository.findByIdempotencyKey("test-key-123") }
        verify(exactly = 1) { userRepository.findById(userId) }
        verify(exactly = 1) { oddRepository.findById(oddId) }
        verify(exactly = 1) { matchRepository.findById(matchId) }
        verify(exactly = 1) { betRepository.save(any()) }
        verify(exactly = 1) {
            kafkaTemplate.send(
                "bets.placed",
                userId.toString(),
                match {
                    it.betId == 1L &&
                    it.userId == userId &&
                    it.oddId == oddId &&
                    it.amount == amount &&
                    it.idempotencyKey == "test-key-123"
                }
            )
        }
    }

    /**
     * Test idempotency - same request twice returns the same bet.
     *
     * **Given**: A bet with the same idempotencyKey already exists
     * **When**: placeBetAsync is called again with same idempotencyKey
     * **Then**: Existing bet is returned without creating a new one
     */
    @Test
    fun `placeBetAsync_withIdempotencyKey_returnsSameBet`() {
        // Arrange
        val existingBet = Bet(
            id = 999L,
            userId = 1L,
            oddId = 100L,
            amount = BigDecimal("50.00"),
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("125.00"),
            status = BetStatus.ACCEPTED,
            idempotencyKey = "duplicate-key"
        )

        val request = PlaceBetRequest(
            userId = 1L,
            oddId = 100L,
            amount = BigDecimal("50.00"),
            idempotencyKey = "duplicate-key"
        )

        every { betRepository.findByIdempotencyKey("duplicate-key") } returns Optional.of(existingBet)

        // Act
        val result = bettingService.placeBetAsync(request)

        // Assert
        assertNotNull(result)
        assertEquals(999L, result.id) // Same bet ID
        assertEquals(BetStatus.ACCEPTED, result.status) // Keeps original status

        // Verify: should NOT create new bet or call other repositories
        verify(exactly = 1) { betRepository.findByIdempotencyKey("duplicate-key") }
        verify(exactly = 0) { userRepository.findById(any()) }
        verify(exactly = 0) { oddRepository.findById(any()) }
        verify(exactly = 0) { matchRepository.findById(any()) }
        verify(exactly = 0) { betRepository.save(any()) }
        verify(exactly = 0) { kafkaTemplate.send(any<String>(), any<String>(), any()) }
    }

    /**
     * Test validation failure when user doesn't exist.
     *
     * **Given**: User ID does not exist in database
     * **When**: placeBetAsync is called
     * **Then**: ResourceNotFoundException is thrown
     */
    @Test
    fun `placeBetAsync_userNotFound_throwsResourceNotFoundException`() {
        // Arrange
        val request = PlaceBetRequest(
            userId = 999L,
            oddId = 100L,
            amount = BigDecimal("50.00")
        )

        every { betRepository.findByIdempotencyKey(any()) } returns Optional.empty()
        every { userRepository.findById(999L) } returns Optional.empty()

        // Act & Assert
        val exception = assertThrows(ResourceNotFoundException::class.java) {
            bettingService.placeBetAsync(request)
        }

        assertTrue(exception.message!!.contains("User not found with id: 999"))

        // Verify: should stop at user validation
        verify(exactly = 1) { userRepository.findById(999L) }
        verify(exactly = 0) { oddRepository.findById(any()) }
        verify(exactly = 0) { betRepository.save(any()) }
    }

    /**
     * Test validation failure when odd doesn't exist.
     *
     * **Given**: Odd ID does not exist in database
     * **When**: placeBetAsync is called
     * **Then**: ResourceNotFoundException is thrown
     */
    @Test
    fun `placeBetAsync_oddNotFound_throwsResourceNotFoundException`() {
        // Arrange
        val user = User(
            id = 1L,
            username = "testuser",
            email = "test@example.com",
            balance = BigDecimal("100.00")
        )

        val request = PlaceBetRequest(
            userId = 1L,
            oddId = 999L,
            amount = BigDecimal("50.00")
        )

        every { betRepository.findByIdempotencyKey(any()) } returns Optional.empty()
        every { userRepository.findById(1L) } returns Optional.of(user)
        every { oddRepository.findById(999L) } returns Optional.empty()

        // Act & Assert
        val exception = assertThrows(ResourceNotFoundException::class.java) {
            bettingService.placeBetAsync(request)
        }

        assertTrue(exception.message!!.contains("Odd not found with id: 999"))

        // Verify: should stop at odd validation
        verify(exactly = 1) { oddRepository.findById(999L) }
        verify(exactly = 0) { matchRepository.findById(any()) }
        verify(exactly = 0) { betRepository.save(any()) }
    }

    /**
     * Test business rule violation when odd is inactive.
     *
     * **Given**: Odd exists but is marked as inactive
     * **When**: placeBetAsync is called
     * **Then**: OddNotAvailableException is thrown
     */
    @Test
    fun `placeBetAsync_oddInactive_throwsOddNotAvailableException`() {
        // Arrange
        val user = User(
            id = 1L,
            username = "testuser",
            email = "test@example.com",
            balance = BigDecimal("100.00")
        )

        val inactiveOdd = Odd(
            id = 100L,
            matchId = 10L,
            market = MarketType.HOME_WIN,
            value = BigDecimal("2.50"),
            active = false // INACTIVE!
        )

        val request = PlaceBetRequest(
            userId = 1L,
            oddId = 100L,
            amount = BigDecimal("50.00")
        )

        every { betRepository.findByIdempotencyKey(any()) } returns Optional.empty()
        every { userRepository.findById(1L) } returns Optional.of(user)
        every { oddRepository.findById(100L) } returns Optional.of(inactiveOdd)

        // Act & Assert
        val exception = assertThrows(OddNotAvailableException::class.java) {
            bettingService.placeBetAsync(request)
        }

        assertTrue(exception.message!!.contains("Odd 100 is not available for betting"))

        // Verify: should stop at odd validation
        verify(exactly = 0) { matchRepository.findById(any()) }
        verify(exactly = 0) { betRepository.save(any()) }
    }

    /**
     * Test validation failure when match doesn't exist.
     *
     * **Given**: Match ID does not exist in database
     * **When**: placeBetAsync is called
     * **Then**: ResourceNotFoundException is thrown
     */
    @Test
    fun `placeBetAsync_matchNotFound_throwsResourceNotFoundException`() {
        // Arrange
        val user = User(
            id = 1L,
            username = "testuser",
            email = "test@example.com",
            balance = BigDecimal("100.00")
        )

        val odd = Odd(
            id = 100L,
            matchId = 999L, // Non-existent match
            market = MarketType.HOME_WIN,
            value = BigDecimal("2.50"),
            active = true
        )

        val request = PlaceBetRequest(
            userId = 1L,
            oddId = 100L,
            amount = BigDecimal("50.00")
        )

        every { betRepository.findByIdempotencyKey(any()) } returns Optional.empty()
        every { userRepository.findById(1L) } returns Optional.of(user)
        every { oddRepository.findById(100L) } returns Optional.of(odd)
        every { matchRepository.findById(999L) } returns Optional.empty()

        // Act & Assert
        val exception = assertThrows(ResourceNotFoundException::class.java) {
            bettingService.placeBetAsync(request)
        }

        assertTrue(exception.message!!.contains("Match not found with id: 999"))

        // Verify: should stop at match validation
        verify(exactly = 1) { matchRepository.findById(999L) }
        verify(exactly = 0) { betRepository.save(any()) }
    }

    /**
     * Test business rule violation when betting is not allowed on the match.
     *
     * **Given**: Match exists but is FINISHED (betting not allowed)
     * **When**: placeBetAsync is called
     * **Then**: BettingNotAllowedException is thrown
     */
    @Test
    fun `placeBetAsync_matchNotAllowingBetting_throwsBettingNotAllowedException`() {
        // Arrange
        val user = User(
            id = 1L,
            username = "testuser",
            email = "test@example.com",
            balance = BigDecimal("100.00")
        )

        val odd = Odd(
            id = 100L,
            matchId = 10L,
            market = MarketType.HOME_WIN,
            value = BigDecimal("2.50"),
            active = true
        )

        val finishedMatch = Match(
            id = 10L,
            homeTeam = "Team A",
            awayTeam = "Team B",
            startTime = LocalDateTime.now().minusHours(2),
            status = MatchStatus.FINISHED // Match is finished!
        )

        val request = PlaceBetRequest(
            userId = 1L,
            oddId = 100L,
            amount = BigDecimal("50.00")
        )

        every { betRepository.findByIdempotencyKey(any()) } returns Optional.empty()
        every { userRepository.findById(1L) } returns Optional.of(user)
        every { oddRepository.findById(100L) } returns Optional.of(odd)
        every { matchRepository.findById(10L) } returns Optional.of(finishedMatch)

        // Act & Assert
        val exception = assertThrows(BettingNotAllowedException::class.java) {
            bettingService.placeBetAsync(request)
        }

        assertTrue(exception.message!!.contains("Betting is not allowed for match 10"))
        assertTrue(exception.message!!.contains("status: FINISHED"))

        // Verify: should stop at match status check
        verify(exactly = 0) { betRepository.save(any()) }
        verify(exactly = 0) { kafkaTemplate.send(any<String>(), any<String>(), any()) }
    }

    /**
     * Test successful bet status retrieval.
     *
     * **Given**: Bet exists in database
     * **When**: getBetStatus is called
     * **Then**: BetStatusResponse is returned with correct data
     */
    @Test
    fun `getBetStatus_success_returnsBetStatusResponse`() {
        // Arrange
        val bet = Bet(
            id = 1L,
            userId = 1L,
            oddId = 100L,
            amount = BigDecimal("50.00"),
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("125.00"),
            status = BetStatus.ACCEPTED,
            idempotencyKey = "test-key"
        )

        every { betRepository.findById(1L) } returns Optional.of(bet)

        // Act
        val result = bettingService.getBetStatus(1L)

        // Assert
        assertNotNull(result)
        assertEquals(1L, result.betId)
        assertEquals(BetStatus.ACCEPTED, result.status)
        assertEquals(BigDecimal("50.00"), result.amount)
        assertEquals(BigDecimal("2.50"), result.oddValue)
        assertEquals(BigDecimal("125.00"), result.potentialWin)

        verify(exactly = 1) { betRepository.findById(1L) }
    }

    /**
     * Test bet status retrieval when bet doesn't exist.
     *
     * **Given**: Bet ID does not exist in database
     * **When**: getBetStatus is called
     * **Then**: ResourceNotFoundException is thrown
     */
    @Test
    fun `getBetStatus_betNotFound_throwsResourceNotFoundException`() {
        // Arrange
        every { betRepository.findById(999L) } returns Optional.empty()

        // Act & Assert
        val exception = assertThrows(ResourceNotFoundException::class.java) {
            bettingService.getBetStatus(999L)
        }

        assertTrue(exception.message!!.contains("Bet not found with id: 999"))

        verify(exactly = 1) { betRepository.findById(999L) }
    }

    /**
     * Test successful retrieval of all bets for a user.
     *
     * **Given**: User has multiple bets in database
     * **When**: getUserBets is called
     * **Then**: List of BetStatusResponse is returned
     */
    @Test
    fun `getUserBets_success_returnsListOfBets`() {
        // Arrange
        val bet1 = Bet(
            id = 1L,
            userId = 1L,
            oddId = 100L,
            amount = BigDecimal("50.00"),
            oddValue = BigDecimal("2.50"),
            potentialWin = BigDecimal("125.00"),
            status = BetStatus.ACCEPTED,
            idempotencyKey = "key1"
        )

        val bet2 = Bet(
            id = 2L,
            userId = 1L,
            oddId = 101L,
            amount = BigDecimal("30.00"),
            oddValue = BigDecimal("3.00"),
            potentialWin = BigDecimal("90.00"),
            status = BetStatus.PENDING,
            idempotencyKey = "key2"
        )

        every { betRepository.findByUserId(1L) } returns listOf(bet1, bet2)

        // Act
        val result = bettingService.getUserBets(1L)

        // Assert
        assertNotNull(result)
        assertEquals(2, result.size)

        assertEquals(1L, result[0].betId)
        assertEquals(BetStatus.ACCEPTED, result[0].status)
        assertEquals(BigDecimal("50.00"), result[0].amount)

        assertEquals(2L, result[1].betId)
        assertEquals(BetStatus.PENDING, result[1].status)
        assertEquals(BigDecimal("30.00"), result[1].amount)

        verify(exactly = 1) { betRepository.findByUserId(1L) }
    }

    /**
     * Test retrieval of bets when user has no bets.
     *
     * **Given**: User has no bets in database
     * **When**: getUserBets is called
     * **Then**: Empty list is returned
     */
    @Test
    fun `getUserBets_noBets_returnsEmptyList`() {
        // Arrange
        every { betRepository.findByUserId(999L) } returns emptyList()

        // Act
        val result = bettingService.getUserBets(999L)

        // Assert
        assertNotNull(result)
        assertTrue(result.isEmpty())

        verify(exactly = 1) { betRepository.findByUserId(999L) }
    }
}
