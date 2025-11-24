package com.example.bettingplatform.model

import jakarta.persistence.*
import java.math.BigDecimal
import java.time.Instant

/**
 * User entity representing a betting platform user.
 *
 * **Concurrency Control**: Uses optimistic locking with @Version annotation to handle
 * concurrent balance updates. This prevents the "lost update" problem when multiple
 * bets are placed simultaneously.
 *
 * Scenario illustrating the lost update problem:
 * 1. User has balance = 100
 * 2. Thread A reads balance (100) and places bet of 50
 * 3. Thread B reads balance (100) and places bet of 60
 * 4. Thread A updates balance to 50
 * 5. Thread B updates balance to 40 (WRONG! Should be rejected)
 *
 * With @Version:
 * - Each update increments version number
 * - If Thread B tries to update with old version, OptimisticLockException is thrown
 * - Application can retry or reject the bet
 *
 * @property id Unique identifier
 * @property username Unique username
 * @property email User's email address
 * @property balance Current account balance (cannot be negative)
 * @property version Optimistic locking version (managed by JPA)
 * @property createdAt Timestamp when user was created
 * @property updatedAt Timestamp when user was last updated
 */
@Entity
@Table(
    name = "users",
    indexes = [
        Index(name = "idx_user_username", columnList = "username", unique = true),
        Index(name = "idx_user_email", columnList = "email", unique = true)
    ]
)
class User(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0,

    @Column(nullable = false, unique = true, length = 50)
    val username: String,

    @Column(nullable = false, unique = true, length = 100)
    val email: String,

    @Column(nullable = false, precision = 19, scale = 2)
    var balance: BigDecimal = BigDecimal.ZERO,

    /**
     * Version field for optimistic locking.
     * JPA automatically increments this on every update.
     * If version doesn't match during update, OptimisticLockException is thrown.
     */
    @Version
    @Column(nullable = false)
    var version: Long = 0,

    @Column(nullable = false, updatable = false)
    val createdAt: Instant = Instant.now(),

    @Column(nullable = false)
    var updatedAt: Instant = Instant.now()
) {
    /**
     * Attempts to deduct amount from balance.
     * @throws IllegalArgumentException if insufficient funds
     */
    fun deductBalance(amount: BigDecimal) {
        require(amount > BigDecimal.ZERO) { "Amount must be positive" }
        require(balance >= amount) { "Insufficient balance. Available: $balance, Required: $amount" }
        balance = balance.subtract(amount)
        updatedAt = Instant.now()
    }

    /**
     * Adds winnings to balance.
     */
    fun addBalance(amount: BigDecimal) {
        require(amount > BigDecimal.ZERO) { "Amount must be positive" }
        balance = balance.add(amount)
        updatedAt = Instant.now()
    }

    override fun toString(): String {
        return "User(id=$id, username='$username', balance=$balance, version=$version)"
    }
}
