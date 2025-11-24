package com.example.bettingplatform.controller

import com.example.bettingplatform.model.dto.BetStatusResponse
import com.example.bettingplatform.model.dto.PlaceBetRequest
import com.example.bettingplatform.model.dto.PlaceBetResponse
import com.example.bettingplatform.service.BettingService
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
     */
    @PostMapping
    @Operation(summary = "Place a new bet", description = "Creates a bet with PENDING status. Processed asynchronously.")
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
}
