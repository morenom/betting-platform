# Sports Betting Platform

A sports betting platform built with Spring Boot and Kotlin, showcasing technical solutions to key challenges in building high-scale betting systems with comprehensive documentation explaining the "why" behind each decision.

## Table of Contents

- [Overview](#overview)
- [Tech Stack](#tech-stack)
- [Key Features & Challenges](#key-features--challenges)
- [Getting Started](#getting-started)
- [API Documentation](#api-documentation)
- [Architecture](#architecture)
- [Testing](#testing)
- [Documentation](#documentation)

## Overview

This platform addresses 7 major technical challenges found in betting systems:

1. **Real-time Odds Engine** - Dynamic odds with Redis caching
2. **ACID Transactions** - Concurrent betting with optimistic locking
3. **Kafka Message Queues** - Asynchronous bet processing
4. **Rate Limiting** - Bucket4j for API protection
5. **Circuit Breaker** - Resilience4j for external API calls
6. **API Versioning** - Supporting multiple API versions
7. **Observability** - Metrics, logging, and health checks

## Tech Stack

- **Framework**: Spring Boot 3.2.0 + Kotlin 1.9.20
- **Database**: PostgreSQL 15 (H2 for tests)
- **Cache**: Redis 7
- **Message Queue**: Apache Kafka 7.5.0
- **Migration**: Flyway
- **Testing**: JUnit 5, MockK, Testcontainers
- **API Docs**: OpenAPI/Swagger
- **Build**: Gradle with Kotlin DSL

## Key Features & Challenges

### 1. Real-time Odds Engine with Redis Caching

**Challenge**: Odds are queried thousands of times per second during popular matches. Database becomes bottleneck.

**Solution**:
- Cache odds in Redis with 60-second TTL
- Cache-Aside pattern: check cache → miss → fetch DB → cache it
- Cache invalidation on odds update + Kafka message for distributed invalidation

**Files**:
- `service/OddsService.kt` - Caching logic with detailed comments
- `config/RedisConfig.kt` - Redis configuration
- `docs/01-odds-engine.md` - Deep dive documentation

### 2. ACID Transactions & Concurrency Control

**Challenge**: Multiple users betting simultaneously can cause "lost update" problem where balance goes negative.

**Solution**:
- Optimistic locking with `@Version` annotation
- Transaction isolation
- Comprehensive error handling for concurrent updates

**Scenario**:
```
User has $100
Thread A: Places $50 bet (reads balance = $100)
Thread B: Places $60 bet (reads balance = $100)  ← Both read same value!
Thread A: Updates balance to $50
Thread B: Updates balance to $40  ← WRONG! Should fail.
```

**Solution**: Optimistic locking throws `OptimisticLockException` on Thread B, preventing the issue.

**Files**:
- `service/BettingService.kt` - Transaction management
- `model/User.kt` - Optimistic locking with @Version
- `docs/02-transactions.md` - Detailed explanation

### 3. Asynchronous Processing with Kafka

**Challenge**: Bet validation and balance deduction take time. Blocking the API response creates poor UX.

**Solution**:
- API immediately returns bet as PENDING
- Bet sent to Kafka topic
- Consumer processes bet asynchronously (validates, deducts balance)
- Client polls for status or receives webhook/notification

**Flow**:
```
1. POST /api/v1/bets → Returns immediately with status=PENDING
2. Message sent to Kafka topic "bets.placed"
3. Consumer picks up message
4. Consumer validates and deducts balance
5. Bet status updated to ACCEPTED/REJECTED
6. Message sent to "bets.processed" topic
7. Client can poll GET /api/v1/bets/{id}/status
```

**Files**:
- `kafka/BetConsumer.kt` - Async processing with extensive documentation
- `config/KafkaConfig.kt` - Kafka topics configuration
- `docs/03-kafka-queues.md` - Kafka deep dive

### 4. API Versioning

**Challenge**: APIs evolve. Need to support old clients while adding new features.

**Solution**:
- URI-based versioning: `/api/v1/bets` and `/api/v2/bets`
- V1: Simple response
- V2: Enhanced response with more details
- Both versions coexist

**Files**:
- `controller/BetControllerV1.kt` - Version 1 API
- `controller/BetControllerV2.kt` - Version 2 API
- `docs/05-versioning.md` - Versioning strategies

## Getting Started

### Prerequisites

- Java 17+
- Docker & Docker Compose
- Gradle (wrapper included)

### 1. Start Infrastructure

Start PostgreSQL, Redis, Kafka, and Zookeeper:

```bash
docker-compose up -d
```

Verify services:
```bash
docker ps
```

You should see 5 containers running:
- `betting-postgres` (PostgreSQL)
- `betting-redis` (Redis)
- `betting-kafka` (Kafka)
- `betting-zookeeper` (Zookeeper)
- `betting-kafka-ui` (Kafka UI at http://localhost:8090)

### 2. Build the Application

```bash
./gradlew build
```

### 3. Run the Application

```bash
./gradlew bootRun
```

Application starts at: http://localhost:8080

### 4. Access API Documentation

Swagger UI: http://localhost:8080/swagger-ui.html

## API Documentation

### Quick Start Examples

#### 1. View Available Odds

```bash
# Get odds for match ID 1
curl http://localhost:8080/api/v1/matches/1/odds
```

#### 2. Place a Bet (V1 API)

```bash
curl -X POST http://localhost:8080/api/v1/bets \
  -H "Content-Type: application/json" \
  -d '{
    "userId": 1,
    "oddId": 1,
    "amount": 10.00
  }'
```

Response:
```json
{
  "betId": 1,
  "status": "PENDING",
  "message": "Bet placed successfully. Use GET /api/v1/bets/1/status to check status."
}
```

#### 3. Check Bet Status

```bash
curl http://localhost:8080/api/v1/bets/1/status
```

Response:
```json
{
  "betId": 1,
  "status": "ACCEPTED",
  "amount": 10.00,
  "oddValue": 2.50,
  "potentialWin": 25.00,
  "placedAt": "2024-01-15T10:30:00Z",
  "processedAt": "2024-01-15T10:30:02Z",
  "rejectionReason": null
}
```

#### 4. Place a Bet (V2 API - Enhanced Response)

```bash
curl -X POST http://localhost:8080/api/v2/bets \
  -H "Content-Type: application/json" \
  -d '{
    "userId": 1,
    "oddId": 2,
    "amount": 20.00
  }'
```

Response includes full bet details immediately:
```json
{
  "betId": 2,
  "status": "PENDING",
  "message": "Bet placed successfully. Processing asynchronously.",
  "amount": 20.00,
  "oddValue": 3.20,
  "potentialWin": 64.00,
  "placedAt": "2024-01-15T10:35:00Z"
}
```

#### 5. Update Odd (Admin Endpoint)

```bash
curl -X POST "http://localhost:8080/api/v1/matches/odds/1/update?newValue=2.75"
```

This will:
- Update the odd value in database
- Invalidate Redis cache
- Publish Kafka message to `odds.updated` topic

### All Available Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/v1/matches/{matchId}/odds` | Get all odds for a match (cached) |
| GET | `/api/v1/matches/odds/{oddId}` | Get specific odd (cached) |
| POST | `/api/v1/matches/odds/{oddId}/update` | Update odd value (admin) |
| POST | `/api/v1/bets` | Place a bet (V1) |
| GET | `/api/v1/bets/{betId}/status` | Get bet status |
| GET | `/api/v1/bets/user/{userId}` | Get all bets for user |
| POST | `/api/v2/bets` | Place a bet (V2 - enhanced response) |
| GET | `/api/v2/bets/{betId}/status` | Get bet status |
| GET | `/api/v2/bets/user/{userId}` | Get all bets for user |
| GET | `/actuator/health` | Health check |
| GET | `/actuator/metrics` | Application metrics |
| GET | `/actuator/prometheus` | Prometheus metrics |

## Architecture

### High-Level Architecture

```
┌─────────────┐         ┌──────────────┐
│   Client    │────────▶│  Spring Boot │
└─────────────┘         │     API      │
                        └──────┬───────┘
                               │
                ┌──────────────┼──────────────┐
                │              │              │
                ▼              ▼              ▼
         ┌──────────┐   ┌──────────┐  ┌──────────┐
         │PostgreSQL│   │  Redis   │  │  Kafka   │
         │          │   │  Cache   │  │  Queue   │
         └──────────┘   └──────────┘  └──────────┘
```

### Bet Processing Flow

```
1. Client POST /api/v1/bets
2. API creates bet (status=PENDING)
3. API publishes to Kafka "bets.placed"
4. API returns immediately
5. Kafka Consumer picks up message
6. Consumer validates bet
7. Consumer deducts user balance
8. Consumer updates bet status
9. Consumer publishes to "bets.processed"
10. Client polls bet status
```

### Data Model

```
users                    matches                 odds
------                   -------                 ----
id (PK)                  id (PK)                 id (PK)
username                 home_team               match_id (FK)
email                    away_team               market
balance                  start_time              value
version (optimistic)     status                  active
created_at               home_score              last_updated
updated_at               away_score

                                                 bets
                                                 ----
                                                 id (PK)
                                                 user_id (FK)
                                                 odd_id (FK)
                                                 amount
                                                 odd_value
                                                 potential_win
                                                 status
                                                 idempotency_key
                                                 rejection_reason
                                                 placed_at
                                                 processed_at
```

## Testing

### Run All Tests

```bash
./gradlew test
```

### Test Categories

1. **Unit Tests** - Service and business logic
2. **Integration Tests** - With Testcontainers (PostgreSQL, Kafka, Redis)
3. **Concurrency Tests** - Testing race conditions
4. **API Tests** - REST endpoint testing

### Key Test Scenarios

- ✅ Concurrent bets with optimistic locking
- ✅ Race condition prevention
- ✅ Insufficient funds handling
- ✅ Kafka producer/consumer flow
- ✅ Redis cache hit/miss
- ✅ Circuit breaker states
- ✅ Rate limiting
- ✅ API versioning

## Documentation

Detailed documentation available in `/docs`:

| Document | Description |
|----------|-------------|
| `01-odds-engine.md` | Deep dive into odds caching strategy |
| `02-transactions.md` | ACID transactions & concurrency control |
| `03-kafka-queues.md` | Async processing with Kafka |
| `04-resilience.md` | Circuit breaker & rate limiting |
| `05-versioning.md` | API versioning strategies |
| `06-concurrency.md` | Handling concurrent updates |
| `07-observability.md` | Monitoring & metrics |
| `architecture-decisions.md` | Architecture Decision Records (ADRs) |

## Project Structure

```
betting-platform/
├── src/
│   ├── main/
│   │   ├── kotlin/com/example/bettingplatform/
│   │   │   ├── config/          # Configuration classes
│   │   │   ├── controller/      # REST endpoints
│   │   │   ├── service/         # Business logic
│   │   │   ├── repository/      # Data access
│   │   │   ├── model/           # Entities & DTOs
│   │   │   ├── kafka/           # Kafka consumers
│   │   │   └── exception/       # Error handling
│   │   └── resources/
│   │       ├── application.yml  # Configuration
│   │       └── db/migration/    # Flyway scripts
│   └── test/                    # Tests
├── docs/                        # Detailed documentation
├── docker-compose.yml          # Infrastructure
└── README.md                   # This file
```

## Monitoring & Observability

### Health Check

```bash
curl http://localhost:8080/actuator/health
```

### Metrics

```bash
curl http://localhost:8080/actuator/metrics
```

### Prometheus Metrics

```bash
curl http://localhost:8080/actuator/prometheus
```

### Kafka UI

Access Kafka UI to monitor topics, messages, and consumer groups:

http://localhost:8090

## Development Tips

### Viewing Logs

Application logs with correlation IDs for request tracing:

```bash
./gradlew bootRun
```

### Database Access

Connect to PostgreSQL:
```bash
docker exec -it betting-postgres psql -U betting_user -d betting_platform
```

### Redis CLI

```bash
docker exec -it betting-redis redis-cli
```

### Reset Everything

```bash
docker-compose down -v
docker-compose up -d
./gradlew bootRun
```

## Next Steps

To extend this project:

1. Add WebSocket/SSE for real-time odds updates
2. Implement proper authentication/authorization
3. Add rate limiting per user
4. Implement Dead Letter Queue (DLQ) for failed messages
5. Add bet settlement logic when matches finish
6. Implement user wallet history
7. Add more comprehensive tests
8. Deploy to Kubernetes
9. Add distributed tracing (Jaeger/Zipkin)
10. Implement caching strategies for different scenarios

## License

MIT License - See LICENSE file for details.

## Contributing

Contributions are welcome. Feel free to fork and submit pull requests.

## Questions?

Each file in the codebase has extensive KDoc comments explaining:
- What the code does
- Why certain decisions were made
- What alternatives exist
- When to use each approach

Start reading from:
1. `service/OddsService.kt` - Caching patterns
2. `service/BettingService.kt` - ACID transactions
3. `kafka/BetConsumer.kt` - Async processing
