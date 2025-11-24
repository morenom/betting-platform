package com.example.bettingplatform.repository

import com.example.bettingplatform.model.Bet
import com.example.bettingplatform.model.BetStatus
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import java.util.*

/**
 * Repository for Bet entity.
 */
@Repository
interface BetRepository : JpaRepository<Bet, Long> {

    /**
     * Finds all bets for a specific user.
     */
    fun findByUserId(userId: Long): List<Bet>

    /**
     * Finds all bets with a specific status.
     */
    fun findByStatus(status: BetStatus): List<Bet>

    /**
     * Finds bet by idempotency key.
     * Used to prevent duplicate bet processing.
     */
    fun findByIdempotencyKey(idempotencyKey: String): Optional<Bet>

    /**
     * Finds all bets for a specific odd.
     * Useful for calculating total wagered amount on an outcome.
     */
    fun findByOddId(oddId: Long): List<Bet>
}
