package com.example.bettingplatform.controller

import com.example.bettingplatform.model.dto.OddResponse
import com.example.bettingplatform.service.OddsService
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.tags.Tag
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import java.math.BigDecimal

/**
 * REST Controller for odds operations.
 *
 * Implements Redis caching for frequently accessed odds data.
 */
@RestController
@RequestMapping("/api/v1/matches")
@Tag(name = "Odds", description = "Operations for managing and viewing odds")
class OddsController(
    private val oddsService: OddsService
) {

    /**
     * Gets all odds for a match (cached in Redis).
     *
     * **Caching Behavior**:
     * - First request: Cache miss, fetches from database, stores in Redis
     * - Subsequent requests: Cache hit, returns from Redis (sub-millisecond latency)
     * - TTL: 60 seconds (configured in application.yml)
     * - Invalidation: Automatic (TTL) + manual (when odds updated)
     */
    @GetMapping("/{matchId}/odds")
    @Operation(
        summary = "Get odds for a match",
        description = "Retrieves all active odds for a match. Results are cached in Redis for 60 seconds."
    )
    fun getOdds(@PathVariable matchId: Long): ResponseEntity<List<OddResponse>> {
        val odds = oddsService.getOddsByMatchId(matchId)
        return ResponseEntity.ok(odds)
    }

    /**
     * Gets a specific odd by ID (cached).
     */
    @GetMapping("/odds/{oddId}")
    @Operation(summary = "Get odd by ID", description = "Retrieves a specific odd. Cached in Redis.")
    fun getOdd(@PathVariable oddId: Long): ResponseEntity<OddResponse> {
        val odd = oddsService.getOddById(oddId)
        return ResponseEntity.ok(odd)
    }

    /**
     * Admin endpoint to update odd value.
     *
     * **Cache Invalidation**:
     * - Clears Redis cache
     * - Publishes Kafka message to notify other instances
     * - Next request will repopulate cache
     *
     * In a real system, this would:
     * - Be protected with authentication/authorization
     * - Have audit logging
     * - Validate business rules (min/max odd values)
     */
    @PostMapping("/odds/{oddId}/update")
    @Operation(
        summary = "Update odd value (Admin)",
        description = "Updates odd value, invalidates cache, publishes Kafka message"
    )
    fun updateOdd(
        @PathVariable oddId: Long,
        @RequestParam newValue: BigDecimal
    ): ResponseEntity<OddResponse> {
        val updatedOdd = oddsService.updateOddValue(oddId, newValue)
        return ResponseEntity.ok(updatedOdd)
    }
}
