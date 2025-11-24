package com.example.bettingplatform.repository

import com.example.bettingplatform.model.MarketType
import com.example.bettingplatform.model.Odd
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import java.util.*

/**
 * Repository for Odd entity.
 */
@Repository
interface OddRepository : JpaRepository<Odd, Long> {

    /**
     * Finds all odds for a specific match.
     */
    fun findByMatchId(matchId: Long): List<Odd>

    /**
     * Finds all active odds for a specific match.
     */
    fun findByMatchIdAndActiveTrue(matchId: Long): List<Odd>

    /**
     * Finds a specific market odd for a match.
     */
    fun findByMatchIdAndMarket(matchId: Long, market: MarketType): Optional<Odd>
}
