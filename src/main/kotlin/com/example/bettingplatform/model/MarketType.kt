package com.example.bettingplatform.model

/**
 * Types of betting markets available.
 *
 * HOME_WIN: Home team wins
 * DRAW: Match ends in a draw
 * AWAY_WIN: Away team wins
 * OVER_2_5: Total goals over 2.5
 * UNDER_2_5: Total goals under 2.5
 */
enum class MarketType {
    HOME_WIN,
    DRAW,
    AWAY_WIN,
    OVER_2_5,
    UNDER_2_5
}
