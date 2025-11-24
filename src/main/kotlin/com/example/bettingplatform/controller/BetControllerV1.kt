package com.example.bettingplatform.controller

import com.example.bettingplatform.model.dto.BetStatusResponse
import com.example.bettingplatform.model.dto.PlaceBetRequest
import com.example.bettingplatform.model.dto.PlaceBetResponse
import com.example.bettingplatform.service.BettingService
import io.github.resilience4j.ratelimiter.annotation.RateLimiter
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.validation.Valid
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

/**
 * REST Controller for betting operations - Version 1.
 *
 * **API Versioning Strategy: URI Versioning**
 *
 * Implements URI-based versioning: /api/v1/... and /api/v2/...
 *
 * **Versioning Strategies**:
 * 1. **URI Versioning** (used here): /api/v1/bets, /api/v2/bets
 *    - Pros: Simple, explicit, easy to test, cache-friendly
 *    - Cons: URL changes for new versions
 *
 * 2. **Header Versioning**: Accept: application/vnd.betting.v1+json
 *    - Pros: Clean URLs, RESTful
 *    - Cons: Harder to test, not cache-friendly
 *
 * 3. **Query Parameter**: /api/bets?version=1
 *    - Pros: Easy to implement
 *    - Cons: Pollutes query params, not standard
 *
 * **When to create a new version?**
 * - Breaking changes: Removing fields, changing types, changing behavior
 * - Non-breaking changes: Adding optional fields can be done in same version
 *
 * **V1 vs V2 Differences**:
 * - V1: Simple response with just betId, status, message
 * - V2: Enhanced response with all bet details (amount, oddValue, potentialWin, etc.)
 *
 * **Rate Limiting Protection**:
 * The placeBet endpoint is protected by rate limiting to prevent:
 * - API abuse
 * - Denial of Service attacks
 * - System overload
 *
 * Configuration (see application.yml):
 * - Limit: 10 requests per 60 seconds per user
 * - When exceeded: Returns HTTP 429 (Too Many Requests)
 * - Fallback: Rejects request with appropriate error message
 */
@RestController
@RequestMapping("/api/v1/bets")
@Tag(name = "Bets V1", description = "Betting operations (Version 1)")
class BetControllerV1(
    private val bettingService: BettingService
) {

    /**
     * Places a new bet (asynchronous processing).
     *
     * The bet is created with status=PENDING and processed asynchronously via Kafka.
     * Use GET /api/v1/bets/{betId}/status to check current status.
     *
     * **Rate Limiting**:
     * - Limited to 10 requests per 60 seconds
     * - If limit exceeded: Returns HTTP 429 with fallback response
     * - Protects system from abuse and overload
     */
    @PostMapping
    @Operation(summary = "Place a new bet", description = "Creates a bet with PENDING status. Processed asynchronously. Rate limited.")
    @RateLimiter(name = "bettingApi", fallbackMethod = "placeBetFallback")
    fun placeBet(@Valid @RequestBody request: PlaceBetRequest): ResponseEntity<PlaceBetResponse> {
        val bet = bettingService.placeBetAsync(request)

        val response = PlaceBetResponse(
            betId = bet.id,
            status = bet.status,
            message = "Bet placed successfully. Use GET /api/v1/bets/${bet.id}/status to check status."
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
     * Fallback method when rate limit is exceeded.
     *
     * **Rate Limiting Fallback**:
     * - Called automatically when rate limit threshold is reached
     * - Returns HTTP 429 (Too Many Requests)
     * - Provides user-friendly error message
     * - No bet is created (protects system resources)
     *
     * **Why Rate Limiting?**
     * - Prevents API abuse
     * - Protects against DoS attacks
     * - Ensures fair usage across all users
     * - Prevents system overload
     *
     * @param request Original bet request
     * @param exception Exception that triggered fallback
     * @return ResponseEntity with error message and HTTP 429 status
     */
    private fun placeBetFallback(
        request: PlaceBetRequest,
        exception: Throwable
    ): ResponseEntity<PlaceBetResponse> {
        val response = PlaceBetResponse(
            betId = 0,
            status = com.example.bettingplatform.model.BetStatus.REJECTED,
            message = "Rate limit exceeded. Too many requests. Please try again in a moment. (Limit: 10 requests per 60 seconds)"
        )

        return ResponseEntity
            .status(429) // HTTP 429 Too Many Requests
            .body(response)
    }
}
