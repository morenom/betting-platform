package com.example.bettingplatform.model.dto

import com.example.bettingplatform.model.BetStatus
import java.math.BigDecimal
import java.time.Instant

/**
 * Response DTO for placed bet (v1).
 *
 * @property betId ID of the created bet
 * @property status Current status (PENDING initially)
 * @property message Human-readable message
 */
data class PlaceBetResponse(
    val betId: Long,
    val status: BetStatus,
    val message: String
)

/**
 * Enhanced response DTO for placed bet (v2).
 *
 * Includes additional information for better client experience.
 *
 * @property betId ID of the created bet
 * @property status Current status
 * @property message Human-readable message
 * @property amount Amount wagered
 * @property oddValue Odd value at time of bet
 * @property potentialWin Potential winnings
 * @property placedAt Timestamp when bet was placed
 */
data class PlaceBetResponseV2(
    val betId: Long,
    val status: BetStatus,
    val message: String,
    val amount: BigDecimal,
    val oddValue: BigDecimal,
    val potentialWin: BigDecimal,
    val placedAt: Instant
)
