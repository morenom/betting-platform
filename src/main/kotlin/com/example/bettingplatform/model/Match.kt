package com.example.bettingplatform.model

import jakarta.persistence.*
import java.time.LocalDateTime

/**
 * Match entity representing a sports match/event.
 *
 * A match can have multiple odds (different markets like HOME_WIN, DRAW, AWAY_WIN).
 * The status determines if betting is still allowed:
 * - SCHEDULED: Betting is open
 * - LIVE: Betting may be restricted or have live odds
 * - FINISHED: No more bets, results are being settled
 * - CANCELLED: Bets are refunded
 *
 * @property id Unique identifier
 * @property homeTeam Name of the home team
 * @property awayTeam Name of the away team
 * @property startTime When the match is scheduled to start
 * @property status Current status of the match
 * @property homeScore Home team score (null if not finished)
 * @property awayScore Away team score (null if not finished)
 */
@Entity
@Table(
    name = "matches",
    indexes = [
        Index(name = "idx_match_status", columnList = "status"),
        Index(name = "idx_match_start_time", columnList = "startTime")
    ]
)
class Match(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0,

    @Column(nullable = false, length = 100)
    val homeTeam: String,

    @Column(nullable = false, length = 100)
    val awayTeam: String,

    @Column(nullable = false)
    val startTime: LocalDateTime,

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    var status: MatchStatus = MatchStatus.SCHEDULED,

    @Column(nullable = true)
    var homeScore: Int? = null,

    @Column(nullable = true)
    var awayScore: Int? = null
) {
    /**
     * Checks if betting is still allowed on this match.
     */
    fun isBettingAllowed(): Boolean {
        return status == MatchStatus.SCHEDULED || status == MatchStatus.LIVE
    }

    /**
     * Finishes the match with given scores.
     */
    fun finish(homeScore: Int, awayScore: Int) {
        this.homeScore = homeScore
        this.awayScore = awayScore
        this.status = MatchStatus.FINISHED
    }

    override fun toString(): String {
        return "Match(id=$id, $homeTeam vs $awayTeam, status=$status)"
    }
}
