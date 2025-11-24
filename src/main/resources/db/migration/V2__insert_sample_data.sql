-- Development and test data

-- Insert test users
INSERT INTO users (username, email, balance, version, created_at, updated_at) VALUES
('john_doe', 'john@example.com', 1000.00, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
('jane_smith', 'jane@example.com', 500.00, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
('bob_wilson', 'bob@example.com', 250.00, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);

-- Insert test matches
INSERT INTO matches (home_team, away_team, start_time, status) VALUES
('Manchester United', 'Liverpool', CURRENT_TIMESTAMP + INTERVAL '2 days', 'SCHEDULED'),
('Barcelona', 'Real Madrid', CURRENT_TIMESTAMP + INTERVAL '3 days', 'SCHEDULED'),
('Bayern Munich', 'Borussia Dortmund', CURRENT_TIMESTAMP + INTERVAL '1 day', 'SCHEDULED');

-- Insert odds for Match 1 (Manchester United vs Liverpool)
INSERT INTO odds (match_id, market, value, active, last_updated) VALUES
(1, 'HOME_WIN', 2.50, TRUE, CURRENT_TIMESTAMP),
(1, 'DRAW', 3.20, TRUE, CURRENT_TIMESTAMP),
(1, 'AWAY_WIN', 2.80, TRUE, CURRENT_TIMESTAMP),
(1, 'OVER_2_5', 1.85, TRUE, CURRENT_TIMESTAMP),
(1, 'UNDER_2_5', 2.00, TRUE, CURRENT_TIMESTAMP);

-- Insert odds for Match 2 (Barcelona vs Real Madrid)
INSERT INTO odds (match_id, market, value, active, last_updated) VALUES
(2, 'HOME_WIN', 2.10, TRUE, CURRENT_TIMESTAMP),
(2, 'DRAW', 3.40, TRUE, CURRENT_TIMESTAMP),
(2, 'AWAY_WIN', 3.50, TRUE, CURRENT_TIMESTAMP),
(2, 'OVER_2_5', 1.75, TRUE, CURRENT_TIMESTAMP),
(2, 'UNDER_2_5', 2.15, TRUE, CURRENT_TIMESTAMP);

-- Insert odds for Match 3 (Bayern Munich vs Borussia Dortmund)
INSERT INTO odds (match_id, market, value, active, last_updated) VALUES
(3, 'HOME_WIN', 1.80, TRUE, CURRENT_TIMESTAMP),
(3, 'DRAW', 3.60, TRUE, CURRENT_TIMESTAMP),
(3, 'AWAY_WIN', 4.20, TRUE, CURRENT_TIMESTAMP),
(3, 'OVER_2_5', 1.65, TRUE, CURRENT_TIMESTAMP),
(3, 'UNDER_2_5', 2.30, TRUE, CURRENT_TIMESTAMP);
