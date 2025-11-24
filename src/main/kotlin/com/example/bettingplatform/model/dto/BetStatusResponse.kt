package com.example.bettingplatform.model.dto

import com.example.bettingplatform.model.BetStatus
import java.math.BigDecimal
import java.time.Instant

/**
 * Response DTO for bet status query.
 *
 * @property betId Bet ID
 * @property status Current status
 * @property amount Amount wagered
 * @property oddValue Odd value
 * @property potentialWin Potential winnings
 * @property placedAt When bet was placed
 * @property processedAt When bet was processed (null if still pending)
 * @property rejectionReason Reason if rejected (null otherwise)
 */
data class BetStatusResponse(
    val betId: Long,
    val status: BetStatus,
    val amount: BigDecimal,
    val oddValue: BigDecimal,
    val potentialWin: BigDecimal,
    val placedAt: Instant,
    val processedAt: Instant?,
    val rejectionReason: String?
)
