package com.example.bettingplatform.repository

import com.example.bettingplatform.model.User
import jakarta.persistence.LockModeType
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Query
import org.springframework.stereotype.Repository
import java.util.*

/**
 * Repository for User entity.
 *
 * **Pessimistic Locking**: The findByIdWithLock method uses pessimistic write lock
 * to ensure no other transaction can read or update the user until the current
 * transaction completes. This is crucial for balance updates to prevent race conditions.
 *
 * Pessimistic vs Optimistic locking:
 * - Pessimistic: Locks the row immediately, other transactions must wait (use for high contention)
 * - Optimistic: No lock, uses version field, fails if another transaction updated first (use for low contention)
 *
 * In betting systems, balance updates have high contention during popular matches,
 * so we provide both approaches.
 */
@Repository
interface UserRepository : JpaRepository<User, Long> {

    /**
     * Finds user by username.
     */
    fun findByUsername(username: String): Optional<User>

    /**
     * Finds user by email.
     */
    fun findByEmail(email: String): Optional<User>

    /**
     * Finds user by ID with pessimistic write lock.
     *
     * This locks the row in the database, preventing other transactions from reading
     * or updating it until the current transaction commits or rolls back.
     *
     * Use this when you need strong consistency and can afford to block other transactions.
     *
     * Use case: Placing multiple bets in rapid succession during a popular match.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT u FROM User u WHERE u.id = :id")
    fun findByIdWithLock(id: Long): Optional<User>
}
