package com.example.bettingplatform.model

/**
 * Status of a sports match.
 *
 * SCHEDULED: Match has been created but hasn't started yet
 * LIVE: Match is currently in progress
 * FINISHED: Match has ended
 * CANCELLED: Match was cancelled (bets should be refunded)
 */
enum class MatchStatus {
    SCHEDULED,
    LIVE,
    FINISHED,
    CANCELLED
}
