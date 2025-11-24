-- Betting Platform Initial Schema
-- This migration creates the core tables for the betting platform

-- Users table with optimistic locking
CREATE TABLE users (
    id BIGSERIAL PRIMARY KEY,
    username VARCHAR(50) NOT NULL UNIQUE,
    email VARCHAR(100) NOT NULL UNIQUE,
    balance DECIMAL(19, 2) NOT NULL DEFAULT 0.00 CHECK (balance >= 0),
    version BIGINT NOT NULL DEFAULT 0,  -- For optimistic locking
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_user_username ON users(username);
CREATE INDEX idx_user_email ON users(email);

-- Matches table
CREATE TABLE matches (
    id BIGSERIAL PRIMARY KEY,
    home_team VARCHAR(100) NOT NULL,
    away_team VARCHAR(100) NOT NULL,
    start_time TIMESTAMP NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('SCHEDULED', 'LIVE', 'FINISHED', 'CANCELLED')),
    home_score INTEGER,
    away_score INTEGER
);

CREATE INDEX idx_match_status ON matches(status);
CREATE INDEX idx_match_start_time ON matches(start_time);

-- Odds table
CREATE TABLE odds (
    id BIGSERIAL PRIMARY KEY,
    match_id BIGINT NOT NULL REFERENCES matches(id),
    market VARCHAR(20) NOT NULL CHECK (market IN ('HOME_WIN', 'DRAW', 'AWAY_WIN', 'OVER_2_5', 'UNDER_2_5')),
    value DECIMAL(10, 2) NOT NULL CHECK (value > 0),
    active BOOLEAN NOT NULL DEFAULT TRUE,
    last_updated TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(match_id, market)
);

CREATE INDEX idx_odd_match ON odds(match_id);
CREATE INDEX idx_odd_match_market ON odds(match_id, market);

-- Bets table
CREATE TABLE bets (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES users(id),
    odd_id BIGINT NOT NULL REFERENCES odds(id),
    amount DECIMAL(19, 2) NOT NULL CHECK (amount > 0),
    odd_value DECIMAL(10, 2) NOT NULL,  -- Frozen odd value at time of bet
    potential_win DECIMAL(19, 2) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'WON', 'LOST', 'REFUNDED')),
    idempotency_key VARCHAR(100) NOT NULL UNIQUE,  -- For idempotent processing
    rejection_reason VARCHAR(500),
    placed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP
);

CREATE INDEX idx_bet_user ON bets(user_id);
CREATE INDEX idx_bet_odd ON bets(odd_id);
CREATE INDEX idx_bet_status ON bets(status);
CREATE INDEX idx_bet_idempotency ON bets(idempotency_key);

-- Comments explaining key design decisions
COMMENT ON COLUMN users.version IS 'Optimistic locking version. Incremented on every update to prevent lost updates.';
COMMENT ON COLUMN users.balance IS 'User balance in the platform currency. Must be non-negative.';
COMMENT ON COLUMN bets.idempotency_key IS 'Unique key to prevent duplicate bet processing if client retries request.';
COMMENT ON COLUMN bets.odd_value IS 'Odd value frozen at time of bet placement. Not affected by later odd changes.';
