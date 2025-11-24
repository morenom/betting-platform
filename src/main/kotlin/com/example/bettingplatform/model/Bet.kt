package com.example.bettingplatform.model

import jakarta.persistence.*
import java.math.BigDecimal
import java.time.Instant

/**
 * Bet entity representing a user's wager on a specific odd.
 *
 * **Lifecycle**:
 * 1. User submits bet via REST API
 * 2. Bet created with status = PENDING
 * 3. Bet sent to Kafka topic for async processing
 * 4. Consumer validates bet (sufficient balance, odd still valid, etc.)
 * 5. If valid: status = ACCEPTED, balance deducted
 * 6. If invalid: status = REJECTED, reason provided
 * 7. When match finishes: status = WON/LOST, winnings credited if won
 *
 * **Idempotency**: The idempotencyKey ensures the same bet isn't processed twice
 * if the client retries the request.
 *
 * @property id Unique identifier
 * @property userId Reference to the user who placed the bet
 * @property oddId Reference to the odd being bet on
 * @property amount Amount wagered
 * @property oddValue Odd value at the time of bet (frozen, not affected by later changes)
 * @property potentialWin Calculated potential winnings (amount * oddValue)
 * @property status Current status of the bet
 * @property idempotencyKey Unique key to prevent duplicate processing
 * @property rejectionReason Reason if bet was rejected
 * @property placedAt Timestamp when bet was placed
 * @property processedAt Timestamp when bet was processed (accepted/rejected)
 */
@Entity
@Table(
    name = "bets",
    indexes = [
        Index(name = "idx_bet_user", columnList = "userId"),
        Index(name = "idx_bet_odd", columnList = "oddId"),
        Index(name = "idx_bet_status", columnList = "status"),
        Index(name = "idx_bet_idempotency", columnList = "idempotencyKey", unique = true)
    ]
)
class Bet(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0,

    @Column(nullable = false)
    val userId: Long,

    @Column(nullable = false)
    val oddId: Long,

    @Column(nullable = false, precision = 19, scale = 2)
    val amount: BigDecimal,

    @Column(nullable = false, precision = 10, scale = 2)
    val oddValue: BigDecimal,

    @Column(nullable = false, precision = 19, scale = 2)
    val potentialWin: BigDecimal,

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    var status: BetStatus = BetStatus.PENDING,

    @Column(nullable = false, unique = true, length = 100)
    val idempotencyKey: String,

    @Column(nullable = true, length = 500)
    var rejectionReason: String? = null,

    @Column(nullable = false)
    val placedAt: Instant = Instant.now(),

    @Column(nullable = true)
    var processedAt: Instant? = null
) {
    /**
     * Accepts the bet.
     */
    fun accept() {
        this.status = BetStatus.ACCEPTED
        this.processedAt = Instant.now()
    }

    /**
     * Rejects the bet with a reason.
     */
    fun reject(reason: String) {
        this.status = BetStatus.REJECTED
        this.rejectionReason = reason
        this.processedAt = Instant.now()
    }

    /**
     * Marks bet as won.
     */
    fun markAsWon() {
        require(status == BetStatus.ACCEPTED) { "Only accepted bets can be won" }
        this.status = BetStatus.WON
    }

    /**
     * Marks bet as lost.
     */
    fun markAsLost() {
        require(status == BetStatus.ACCEPTED) { "Only accepted bets can be lost" }
        this.status = BetStatus.LOST
    }

    override fun toString(): String {
        return "Bet(id=$id, userId=$userId, oddId=$oddId, amount=$amount, status=$status)"
    }
}
