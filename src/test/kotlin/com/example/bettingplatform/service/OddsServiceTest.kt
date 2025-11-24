package com.example.bettingplatform.service

import com.example.bettingplatform.exception.ResourceNotFoundException
import com.example.bettingplatform.model.MarketType
import com.example.bettingplatform.model.Odd
import com.example.bettingplatform.model.dto.OddUpdatedMessage
import com.example.bettingplatform.repository.OddRepository
import io.mockk.*
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import java.math.BigDecimal
import java.time.Instant
import java.util.*
import java.util.concurrent.CompletableFuture

/**
 * Unit tests for OddsService.
 *
 * These tests verify the odds management functionality including:
 * - Reading odds with caching strategy (Cache-Aside pattern)
 * - Updating odds with cache invalidation
 * - Publishing Kafka messages for distributed cache synchronization
 *
 * **Testing Strategy**:
 * - Use MockK to mock OddRepository and KafkaTemplate
 * - Test @Cacheable and @CacheEvict annotations behavior (cache behavior itself is not tested in unit tests)
 * - Verify proper exception handling for missing odds
 * - Ensure Kafka messages are published on updates
 *
 * **Note on Cache Testing**:
 * Cache behavior (@Cacheable, @CacheEvict) is an infrastructure concern that's better tested
 * in integration tests with actual Redis. Unit tests focus on business logic and verify
 * that the correct repository methods are called.
 *
 * **Key Scenarios Covered**:
 * 1. Fetching odds by match ID (cache miss scenario)
 * 2. Fetching odds by odd ID
 * 3. Handling missing odds (ResourceNotFoundException)
 * 4. Updating odds with Kafka notification
 * 5. Update failure when odd doesn't exist
 */
class OddsServiceTest {

    // Mocked dependencies
    private lateinit var oddRepository: OddRepository
    private lateinit var kafkaTemplate: KafkaTemplate<String, OddUpdatedMessage>

    // Service under test
    private lateinit var oddsService: OddsService

    @BeforeEach
    fun setup() {
        // Initialize mocks
        oddRepository = mockk()
        kafkaTemplate = mockk()

        // Create service with mocked dependencies
        oddsService = OddsService(
            oddRepository = oddRepository,
            kafkaTemplate = kafkaTemplate
        )
    }

    @AfterEach
    fun tearDown() {
        // Clear all mocks after each test
        clearAllMocks()
    }

    /**
     * Test fetching odds by match ID successfully.
     *
     * **Given**: Match has multiple active odds
     * **When**: getOddsByMatchId is called
     * **Then**: List of OddResponse is returned
     *
     * **Cache Behavior**: In production, this would be cached. In unit test,
     * we verify the repository method is called (cache miss scenario).
     */
    @Test
    fun `getOddsByMatchId_success_returnsListOfOdds`() {
        // Arrange
        val matchId = 10L
        val now = Instant.now()

        val odd1 = Odd(
            id = 100L,
            matchId = matchId,
            market = MarketType.HOME_WIN,
            value = BigDecimal("2.50"),
            active = true,
            lastUpdated = now
        )

        val odd2 = Odd(
            id = 101L,
            matchId = matchId,
            market = MarketType.DRAW,
            value = BigDecimal("3.20"),
            active = true,
            lastUpdated = now
        )

        val odd3 = Odd(
            id = 102L,
            matchId = matchId,
            market = MarketType.AWAY_WIN,
            value = BigDecimal("2.80"),
            active = true,
            lastUpdated = now
        )

        every { oddRepository.findByMatchIdAndActiveTrue(matchId) } returns listOf(odd1, odd2, odd3)

        // Act
        val result = oddsService.getOddsByMatchId(matchId)

        // Assert
        assertNotNull(result)
        assertEquals(3, result.size)

        // Verify first odd
        assertEquals(100L, result[0].id)
        assertEquals(matchId, result[0].matchId)
        assertEquals(MarketType.HOME_WIN, result[0].market)
        assertEquals(BigDecimal("2.50"), result[0].value)
        assertTrue(result[0].active)

        // Verify second odd
        assertEquals(101L, result[1].id)
        assertEquals(MarketType.DRAW, result[1].market)
        assertEquals(BigDecimal("3.20"), result[1].value)

        // Verify third odd
        assertEquals(102L, result[2].id)
        assertEquals(MarketType.AWAY_WIN, result[2].market)
        assertEquals(BigDecimal("2.80"), result[2].value)

        // Verify repository was called
        verify(exactly = 1) { oddRepository.findByMatchIdAndActiveTrue(matchId) }
    }

    /**
     * Test fetching a specific odd by ID successfully.
     *
     * **Given**: Odd exists in database
     * **When**: getOddById is called
     * **Then**: OddResponse is returned with correct data
     */
    @Test
    fun `getOddById_success_returnsOddResponse`() {
        // Arrange
        val oddId = 100L
        val matchId = 10L
        val now = Instant.now()

        val odd = Odd(
            id = oddId,
            matchId = matchId,
            market = MarketType.HOME_WIN,
            value = BigDecimal("2.50"),
            active = true,
            lastUpdated = now
        )

        every { oddRepository.findById(oddId) } returns Optional.of(odd)

        // Act
        val result = oddsService.getOddById(oddId)

        // Assert
        assertNotNull(result)
        assertEquals(oddId, result.id)
        assertEquals(matchId, result.matchId)
        assertEquals(MarketType.HOME_WIN, result.market)
        assertEquals(BigDecimal("2.50"), result.value)
        assertTrue(result.active)
        assertEquals(now, result.lastUpdated)

        // Verify repository was called
        verify(exactly = 1) { oddRepository.findById(oddId) }
    }

    /**
     * Test fetching odd by ID when it doesn't exist.
     *
     * **Given**: Odd ID does not exist in database
     * **When**: getOddById is called
     * **Then**: ResourceNotFoundException is thrown
     */
    @Test
    fun `getOddById_notFound_throwsResourceNotFoundException`() {
        // Arrange
        val oddId = 999L
        every { oddRepository.findById(oddId) } returns Optional.empty()

        // Act & Assert
        val exception = assertThrows(ResourceNotFoundException::class.java) {
            oddsService.getOddById(oddId)
        }

        assertTrue(exception.message!!.contains("Odd not found with id: 999"))

        // Verify repository was called
        verify(exactly = 1) { oddRepository.findById(oddId) }
    }

    /**
     * Test updating odd value successfully with cache invalidation and Kafka notification.
     *
     * **Given**: Odd exists in database
     * **When**: updateOddValue is called
     * **Then**: Odd is updated, cache is evicted, and Kafka message is published
     *
     * **Cache Behavior**: @CacheEvict(allEntries=true) clears entire cache.
     * In unit test, we verify the repository save is called.
     *
     * **Kafka Behavior**: Message published to 'odds.updated' topic with old/new values.
     */
    @Test
    fun `updateOddValue_success_updatesAndPublishesToKafka`() {
        // Arrange
        val oddId = 100L
        val matchId = 10L
        val oldValue = BigDecimal("2.50")
        val newValue = BigDecimal("2.80")

        val odd = Odd(
            id = oddId,
            matchId = matchId,
            market = MarketType.HOME_WIN,
            value = oldValue,
            active = true
        )

        // After update, the odd will have new value
        val updatedOdd = Odd(
            id = oddId,
            matchId = matchId,
            market = MarketType.HOME_WIN,
            value = newValue,
            active = true
        )

        every { oddRepository.findById(oddId) } returns Optional.of(odd)
        every { oddRepository.save(any()) } returns updatedOdd

        // Mock Kafka send
        val kafkaFuture = CompletableFuture<SendResult<String, OddUpdatedMessage>>()
        kafkaFuture.complete(mockk(relaxed = true))
        every { kafkaTemplate.send(any<String>(), any<String>(), any()) } returns kafkaFuture

        // Act
        val result = oddsService.updateOddValue(oddId, newValue)

        // Assert
        assertNotNull(result)
        assertEquals(oddId, result.id)
        assertEquals(newValue, result.value)
        assertEquals(MarketType.HOME_WIN, result.market)

        // Verify repository interactions
        verify(exactly = 1) { oddRepository.findById(oddId) }
        verify(exactly = 1) { oddRepository.save(any()) }

        // Verify Kafka message was published with correct data
        verify(exactly = 1) {
            kafkaTemplate.send(
                "odds.updated",
                matchId.toString(),
                match {
                    it.oddId == oddId &&
                    it.matchId == matchId &&
                    it.market == MarketType.HOME_WIN &&
                    it.oldValue == oldValue &&
                    it.newValue == newValue
                }
            )
        }

        // Verify odd.updateValue was called (changes internal state)
        // The odd should have its value updated
        verify(exactly = 1) { oddRepository.save(match { savedOdd ->
            savedOdd.value == newValue
        })}
    }

    /**
     * Test updating odd value when odd doesn't exist.
     *
     * **Given**: Odd ID does not exist in database
     * **When**: updateOddValue is called
     * **Then**: ResourceNotFoundException is thrown
     *
     * **Important**: No cache eviction or Kafka message should happen if odd doesn't exist.
     */
    @Test
    fun `updateOddValue_notFound_throwsResourceNotFoundException`() {
        // Arrange
        val oddId = 999L
        val newValue = BigDecimal("2.80")

        every { oddRepository.findById(oddId) } returns Optional.empty()

        // Act & Assert
        val exception = assertThrows(ResourceNotFoundException::class.java) {
            oddsService.updateOddValue(oddId, newValue)
        }

        assertTrue(exception.message!!.contains("Odd not found with id: 999"))

        // Verify repository was queried but no save or Kafka publish occurred
        verify(exactly = 1) { oddRepository.findById(oddId) }
        verify(exactly = 0) { oddRepository.save(any()) }
        verify(exactly = 0) { kafkaTemplate.send(any<String>(), any<String>(), any()) }
    }
}
