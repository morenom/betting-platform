package com.example.bettingplatform.controller

import com.example.bettingplatform.model.dto.BetStatusResponse
import com.example.bettingplatform.model.dto.PlaceBetRequest
import com.example.bettingplatform.model.dto.PlaceBetResponseV2
import com.example.bettingplatform.service.BettingService
import io.github.resilience4j.ratelimiter.annotation.RateLimiter
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

/**
 * REST Controller for betting operations - Version 2.
 *
 * **What's new in V2?**
 * - Enhanced response: Returns complete bet information immediately
 * - Better client experience: Client gets all details without additional request
 * - Same request format: Backward compatible input
 *
 * **Migration Strategy**:
 * - V1 remains available for existing clients
 * - New clients should use V2
 * - Eventually deprecate V1 (after grace period)
 *
 * In a real system, you might also add:
 * - Rate limiting per version
 * - Different SLAs per version
 * - Metrics per version
 */
@RestController
@RequestMapping("/api/v2/bets")
@Tag(name = "Bets V2", description = "Betting operations (Version 2 - Enhanced)")
class BetControllerV2(
    private val bettingService: BettingService
) {

    /**
     * Places a new bet with enhanced response (V2).
     *
     * Unlike V1, this returns complete bet information in the response.
     *
     * **Rate Limiting**:
     * - Limited to 10 requests per 60 seconds
     * - If limit exceeded: Returns HTTP 429 with fallback response
     * - Protects system from abuse and overload
     */
    @PostMapping
    @Operation(
        summary = "Place a new bet (V2)",
        description = "Creates a bet with PENDING status. Returns complete bet information. Rate limited."
    )
    @RateLimiter(name = "bettingApi", fallbackMethod = "placeBetFallback")
    fun placeBet(@Valid @RequestBody request: PlaceBetRequest): ResponseEntity<PlaceBetResponseV2> {
        val bet = bettingService.placeBetAsync(request)

        val response = PlaceBetResponseV2(
            betId = bet.id,
            status = bet.status,
            message = "Bet placed successfully. Processing asynchronously.",
            amount = bet.amount,
            oddValue = bet.oddValue,
            potentialWin = bet.potentialWin,
            placedAt = bet.placedAt
        )

        return ResponseEntity
            .status(HttpStatus.CREATED)
            .body(response)
    }

    /**
     * Gets bet status by ID.
     */
    @GetMapping("/{betId}/status")
    @Operation(summary = "Get bet status", description = "Retrieves current status of a bet")
    fun getBetStatus(@PathVariable betId: Long): ResponseEntity<BetStatusResponse> {
        val status = bettingService.getBetStatus(betId)
        return ResponseEntity.ok(status)
    }

    /**
     * Gets all bets for a user.
     */
    @GetMapping("/user/{userId}")
    @Operation(summary = "Get user bets", description = "Retrieves all bets for a specific user")
    fun getUserBets(@PathVariable userId: Long): ResponseEntity<List<BetStatusResponse>> {
        val bets = bettingService.getUserBets(userId)
        return ResponseEntity.ok(bets)
    }

    /**
     * Fallback method when rate limit is exceeded (V2).
     *
     * Returns enhanced error response with HTTP 429.
     */
    private fun placeBetFallback(
        request: PlaceBetRequest,
        exception: Throwable
    ): ResponseEntity<PlaceBetResponseV2> {
        val response = PlaceBetResponseV2(
            betId = 0,
            status = com.example.bettingplatform.model.BetStatus.REJECTED,
            message = "Rate limit exceeded. Too many requests. Please try again in a moment. (Limit: 10 requests per 60 seconds)",
            amount = request.amount,
            oddValue = java.math.BigDecimal.ZERO,
            potentialWin = java.math.BigDecimal.ZERO,
            placedAt = java.time.Instant.now()
        )

        return ResponseEntity
            .status(429) // HTTP 429 Too Many Requests
            .body(response)
    }
}
