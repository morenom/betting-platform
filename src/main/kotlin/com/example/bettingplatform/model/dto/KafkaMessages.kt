package com.example.bettingplatform.model.dto

import com.example.bettingplatform.model.BetStatus
import com.example.bettingplatform.model.MarketType
import java.math.BigDecimal
import java.time.Instant

/**
 * Kafka message sent when a bet is placed.
 * Published to 'bets.placed' topic.
 *
 * This message triggers asynchronous processing of the bet by a consumer.
 *
 * @property betId ID of the bet
 * @property userId User who placed the bet
 * @property oddId Odd being bet on
 * @property amount Amount wagered
 * @property idempotencyKey Key for idempotent processing
 * @property timestamp When message was created
 */
data class BetPlacedMessage(
    val betId: Long,
    val userId: Long,
    val oddId: Long,
    val amount: BigDecimal,
    val idempotencyKey: String,
    val timestamp: Instant = Instant.now()
)

/**
 * Kafka message sent after bet is processed.
 * Published to 'bets.processed' topic.
 *
 * Consumers can use this to update UI, send notifications, etc.
 *
 * @property betId ID of the bet
 * @property userId User who placed the bet
 * @property status Final status (ACCEPTED or REJECTED)
 * @property rejectionReason Reason if rejected
 * @property timestamp When message was created
 */
data class BetProcessedMessage(
    val betId: Long,
    val userId: Long,
    val status: BetStatus,
    val rejectionReason: String? = null,
    val timestamp: Instant = Instant.now()
)

/**
 * Kafka message sent when odds are updated.
 * Published to 'odds.updated' topic.
 *
 * Consumers can use this to invalidate cache, update UI, etc.
 *
 * @property oddId ID of the odd
 * @property matchId Match ID
 * @property market Market type
 * @property oldValue Previous odd value
 * @property newValue New odd value
 * @property timestamp When update occurred
 */
data class OddUpdatedMessage(
    val oddId: Long,
    val matchId: Long,
    val market: MarketType,
    val oldValue: BigDecimal,
    val newValue: BigDecimal,
    val timestamp: Instant = Instant.now()
)
