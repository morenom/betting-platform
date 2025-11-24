package com.example.bettingplatform.controller

import com.example.bettingplatform.service.ExternalOddsProviderService
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.responses.ApiResponse
import io.swagger.v3.oas.annotations.tags.Tag
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import java.math.BigDecimal

/**
 * Admin controller for testing resilience patterns (Circuit Breaker).
 *
 * **Purpose**: Demonstrates Circuit Breaker behavior with a simulated external service.
 *
 * **Endpoints**:
 * - GET /api/admin/odds/external/{matchId} - Fetch odds from external provider (with circuit breaker)
 * - POST /api/admin/odds/external/reset - Reset simulation (for testing)
 *
 * **Testing Circuit Breaker**:
 * 1. Call /api/admin/odds/external/1 multiple times (first 5 succeed)
 * 2. Continue calling (failures start occurring ~70% of time)
 * 3. After 50% failure rate: circuit opens
 * 4. Subsequent calls fail fast with fallback (no external call)
 * 5. After 10 seconds: circuit enters half-open state
 * 6. If test calls succeed: circuit closes
 * 7. If test calls fail: circuit reopens
 *
 * **Observing Circuit Breaker**:
 * - Check logs for "Circuit breaker activated" messages
 * - Monitor Actuator: /actuator/circuitbreakers
 * - Monitor metrics: /actuator/metrics/resilience4j.circuitbreaker.calls
 */
@RestController
@RequestMapping("/api/admin")
@Tag(name = "Admin", description = "Admin endpoints for testing and demonstration")
class AdminController(
    private val externalOddsProviderService: ExternalOddsProviderService
) {

    /**
     * Fetch odds from external provider (demonstrates circuit breaker).
     *
     * **Circuit Breaker Protection**:
     * - Service call protected by circuit breaker
     * - If service fails repeatedly, circuit opens
     * - Failed requests return fallback value
     * - Circuit auto-recovers after wait duration
     *
     * **Expected Behavior**:
     * - Calls 1-5: Success (odds returned)
     * - Calls 6+: ~70% fail, ~30% succeed
     * - After 50% failure threshold: Circuit opens
     * - While open: Fallback returns 2.00 immediately
     * - After 10s: Circuit half-open, test requests allowed
     *
     * @param matchId Match ID
     * @return OddsResponse with current circuit breaker state
     */
    @GetMapping("/odds/external/{matchId}")
    @Operation(
        summary = "Fetch odds from external provider",
        description = "Demonstrates circuit breaker. First 5 calls succeed, then service degrades with 70% failure rate."
    )
    @ApiResponse(responseCode = "200", description = "Odds fetched successfully or fallback used")
    fun fetchExternalOdds(@PathVariable matchId: Long): ResponseEntity<ExternalOddsResponse> {
        val callNumber = externalOddsProviderService.getCallCount() + 1
        val odds = externalOddsProviderService.fetchOddsFromProvider(matchId)

        return ResponseEntity.ok(
            ExternalOddsResponse(
                matchId = matchId,
                odds = odds,
                callNumber = callNumber,
                message = "Odds fetched successfully. Circuit breaker protecting external call."
            )
        )
    }

    /**
     * Reset external provider simulation.
     *
     * **Purpose**: Reset call counter to re-demonstrate circuit breaker behavior.
     *
     * Useful for:
     * - Testing/demo purposes
     * - Resetting to initial state without restarting application
     */
    @PostMapping("/odds/external/reset")
    @Operation(
        summary = "Reset external provider simulation",
        description = "Resets call counter to re-demonstrate circuit breaker behavior"
    )
    @ApiResponse(responseCode = "200", description = "Simulation reset successfully")
    fun resetExternalProvider(): ResponseEntity<Map<String, String>> {
        externalOddsProviderService.resetCallCounter()
        return ResponseEntity.ok(
            mapOf(
                "message" to "External provider simulation reset",
                "info" to "Next 5 calls will succeed, then service will degrade"
            )
        )
    }
}

/**
 * Response DTO for external odds fetch.
 */
data class ExternalOddsResponse(
    val matchId: Long,
    val odds: BigDecimal,
    val callNumber: Int,
    val message: String
)
