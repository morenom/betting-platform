package com.example.bettingplatform.model.dto

import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.NotNull
import jakarta.validation.constraints.Positive
import java.math.BigDecimal

/**
 * Request DTO for placing a bet.
 *
 * Used for both v1 and v2 API versions.
 *
 * @property userId ID of the user placing the bet
 * @property oddId ID of the odd being bet on
 * @property amount Amount to wager (must be positive)
 * @property idempotencyKey Optional key for idempotent processing (auto-generated if not provided)
 */
data class PlaceBetRequest(
    @field:NotNull(message = "User ID is required")
    @field:Positive(message = "User ID must be positive")
    val userId: Long,

    @field:NotNull(message = "Odd ID is required")
    @field:Positive(message = "Odd ID must be positive")
    val oddId: Long,

    @field:NotNull(message = "Amount is required")
    @field:DecimalMin(value = "0.01", message = "Amount must be at least 0.01")
    val amount: BigDecimal,

    val idempotencyKey: String? = null
)
