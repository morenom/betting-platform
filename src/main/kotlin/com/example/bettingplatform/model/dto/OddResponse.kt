package com.example.bettingplatform.model.dto

import com.example.bettingplatform.model.MarketType
import java.math.BigDecimal
import java.time.Instant

/**
 * Response DTO for odd information.
 *
 * @property id Odd ID
 * @property matchId Match ID
 * @property market Market type
 * @property value Current odd value
 * @property active Whether odd is available for betting
 * @property lastUpdated When odd was last updated
 */
data class OddResponse(
    val id: Long,
    val matchId: Long,
    val market: MarketType,
    val value: BigDecimal,
    val active: Boolean,
    val lastUpdated: Instant
)
