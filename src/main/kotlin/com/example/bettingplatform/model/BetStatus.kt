package com.example.bettingplatform.model

/**
 * Status of a bet throughout its lifecycle.
 *
 * PENDING: Bet has been received and is being processed
 * ACCEPTED: Bet has been validated and accepted (money deducted from user balance)
 * REJECTED: Bet was rejected due to validation failure (insufficient funds, invalid odds, etc.)
 * WON: Match finished and user won the bet
 * LOST: Match finished and user lost the bet
 * REFUNDED: Bet was refunded (match cancelled, odds error, etc.)
 */
enum class BetStatus {
    PENDING,
    ACCEPTED,
    REJECTED,
    WON,
    LOST,
    REFUNDED
}
