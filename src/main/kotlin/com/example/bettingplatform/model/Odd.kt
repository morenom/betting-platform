package com.example.bettingplatform.model

import jakarta.persistence.*
import java.math.BigDecimal
import java.time.Instant

/**
 * Odd (or "quote") entity representing a betting market for a match.
 *
 * Odds change dynamically based on:
 * - Betting volume (many people betting on one outcome)
 * - Match events (goals, red cards, injuries)
 * - External data providers
 *
 * **Caching Strategy**: Odds are cached in Redis with TTL to reduce database load.
 * Cache is invalidated when odds are updated.
 *
 * Use case: Manchester United vs Liverpool
 * - Odd 1: MarketType.HOME_WIN, value = 2.50 (bet 10, win 25)
 * - Odd 2: MarketType.DRAW, value = 3.20 (bet 10, win 32)
 * - Odd 3: MarketType.AWAY_WIN, value = 2.80 (bet 10, win 28)
 *
 * @property id Unique identifier
 * @property matchId Reference to the match
 * @property market Type of betting market (HOME_WIN, DRAW, etc.)
 * @property value Current odd value (e.g., 2.50 means bet 1, win 2.50)
 * @property active Whether this odd is currently available for betting
 * @property lastUpdated When this odd was last updated
 */
@Entity
@Table(
    name = "odds",
    indexes = [
        Index(name = "idx_odd_match", columnList = "matchId"),
        Index(name = "idx_odd_match_market", columnList = "matchId,market", unique = true)
    ]
)
class Odd(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0,

    @Column(nullable = false)
    val matchId: Long,

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    val market: MarketType,

    @Column(nullable = false, precision = 10, scale = 2)
    var value: BigDecimal,

    @Column(nullable = false)
    var active: Boolean = true,

    @Column(nullable = false)
    var lastUpdated: Instant = Instant.now()
) {
    /**
     * Updates the odd value and timestamp.
     * This should trigger cache invalidation in the service layer.
     */
    fun updateValue(newValue: BigDecimal) {
        require(newValue > BigDecimal.ZERO) { "Odd value must be positive" }
        this.value = newValue
        this.lastUpdated = Instant.now()
    }

    /**
     * Calculates potential winnings for a given stake.
     * Formula: stake * odd_value
     */
    fun calculatePotentialWin(stake: BigDecimal): BigDecimal {
        return stake.multiply(value)
    }

    override fun toString(): String {
        return "Odd(id=$id, matchId=$matchId, market=$market, value=$value, active=$active)"
    }
}
