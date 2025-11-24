package com.example.bettingplatform.repository

import com.example.bettingplatform.model.Match
import com.example.bettingplatform.model.MatchStatus
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.stereotype.Repository
import java.time.LocalDateTime

/**
 * Repository for Match entity.
 */
@Repository
interface MatchRepository : JpaRepository<Match, Long> {

    /**
     * Finds all matches with given status.
     */
    fun findByStatus(status: MatchStatus): List<Match>

    /**
     * Finds all matches starting between given date range.
     */
    fun findByStartTimeBetween(start: LocalDateTime, end: LocalDateTime): List<Match>

    /**
     * Finds all upcoming matches (scheduled or live).
     */
    fun findByStatusIn(statuses: List<MatchStatus>): List<Match>
}
