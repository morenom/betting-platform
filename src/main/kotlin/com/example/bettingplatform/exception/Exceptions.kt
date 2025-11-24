package com.example.bettingplatform.exception

/**
 * Custom exceptions for the betting platform.
 */

/**
 * Thrown when a requested resource is not found.
 */
class ResourceNotFoundException(message: String) : RuntimeException(message)

/**
 * Thrown when a bet validation fails.
 */
class BetValidationException(message: String) : RuntimeException(message)

/**
 * Thrown when user has insufficient funds.
 */
class InsufficientFundsException(message: String) : RuntimeException(message)

/**
 * Thrown when an odd is no longer available.
 */
class OddNotAvailableException(message: String) : RuntimeException(message)

/**
 * Thrown when betting on a match is not allowed.
 */
class BettingNotAllowedException(message: String) : RuntimeException(message)

/**
 * Thrown when a duplicate operation is detected (idempotency).
 */
class DuplicateOperationException(message: String) : RuntimeException(message)
