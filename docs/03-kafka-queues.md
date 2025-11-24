# Asynchronous Processing with Apache Kafka

## The Problem: Blocking API Responses

### Without Asynchronous Processing

```
User clicks "Place Bet"
    ↓
API receives request
    ↓
Validate user exists (50ms)
    ↓
Validate odd exists (50ms)
    ↓
Check match status (30ms)
    ↓
Deduct user balance (100ms - needs transaction)
    ↓
Save bet to database (80ms)
    ↓
Return response to user

Total: ~310ms per bet
```

**Problems**:
- User waits 310ms for response (poor UX)
- API server blocked during processing (limited scalability)
- If any step fails late, user waited for nothing
- Can't scale validation independently from API servers

### With Asynchronous Processing (Kafka)

```
User clicks "Place Bet"
    ↓
API receives request
    ↓
Create bet with status=PENDING (20ms)
    ↓
Publish to Kafka (5ms)
    ↓
Return response immediately

Total: ~25ms for user response (12x faster!)

Meanwhile, in the background:
Kafka Consumer picks up message
    ↓
Validates and processes bet
    ↓
Updates bet status to ACCEPTED/REJECTED
    ↓
Publishes result to another Kafka topic
```

## Kafka Fundamentals

### What is Kafka?

Apache Kafka is a distributed event streaming platform. Think of it as:
- A super-fast, persistent message queue
- A commit log that never forgets
- A distributed database for events

### Key Concepts

#### 1. Topics

A topic is a category of messages.

```
Topic: bets.placed
├── Message 1: Bet from user 123
├── Message 2: Bet from user 456
├── Message 3: Bet from user 123
└── Message 4: Bet from user 789
```

#### 2. Partitions

Each topic is split into partitions for parallel processing.

```
Topic: bets.placed (3 partitions)

Partition 0: [Msg1] [Msg4] [Msg7]
Partition 1: [Msg2] [Msg5] [Msg8]
Partition 2: [Msg3] [Msg6] [Msg9]
```

**Key Decision**: Messages with the same key go to the same partition.

```kotlin
// We use userId as key
kafkaTemplate.send("bets.placed", user.id.toString(), message)
```

This ensures:
- All bets from user 123 go to same partition
- Processed in order by same consumer
- Different users processed in parallel

#### 3. Consumer Groups

Multiple consumers can work together as a group.

```
Consumer Group: bet-processor-group

Partition 0 → Consumer Instance A
Partition 1 → Consumer Instance B
Partition 2 → Consumer Instance C
```

Each partition is consumed by exactly one consumer in the group.

#### 4. Offsets

Each consumer tracks which messages it has processed using offsets.

```
Partition 0: [0] [1] [2] [3] [4] [5] [6]
                        ↑
                    Consumer offset = 3
                    (processed messages 0-3, next will be 4)
```

## Our Kafka Implementation

### Topics

We use 3 topics:

#### 1. `bets.placed`

Published when user places a bet.

```kotlin
data class BetPlacedMessage(
    val betId: Long,
    val userId: Long,
    val oddId: Long,
    val amount: BigDecimal,
    val idempotencyKey: String,
    val timestamp: Instant
)
```

#### 2. `bets.processed`

Published when bet processing completes.

```kotlin
data class BetProcessedMessage(
    val betId: Long,
    val userId: Long,
    val status: BetStatus,  // ACCEPTED or REJECTED
    val rejectionReason: String? = null,
    val timestamp: Instant
)
```

#### 3. `odds.updated`

Published when odds change.

```kotlin
data class OddUpdatedMessage(
    val oddId: Long,
    val matchId: Long,
    val market: MarketType,
    val oldValue: BigDecimal,
    val newValue: BigDecimal,
    val timestamp: Instant
)
```

### Message Flow

```
┌─────────┐       publish        ┌─────────────┐
│   API   │──────────────────────▶│   bets.     │
│ Server  │   BetPlacedMessage   │   placed    │
└─────────┘                       └──────┬──────┘
                                         │
                                         │ consume
                                         │
                                         ▼
                                  ┌─────────────┐
                                  │    Bet      │
                                  │  Consumer   │
                                  └──────┬──────┘
                                         │
                                         │ publish
                                         ▼
                                  ┌─────────────┐
                                  │   bets.     │
                                  │  processed  │
                                  └─────────────┘
```

### Producer (In BettingService)

```kotlin
@Service
class BettingService(
    private val kafkaTemplate: KafkaTemplate<String, BetPlacedMessage>
) {
    @Transactional
    fun placeBetAsync(request: PlaceBetRequest): Bet {
        // Create bet with PENDING status
        val bet = betRepository.save(Bet(..., status = PENDING))

        // Publish to Kafka
        val message = BetPlacedMessage(
            betId = bet.id,
            userId = bet.userId,
            oddId = bet.oddId,
            amount = bet.amount,
            idempotencyKey = bet.idempotencyKey
        )

        // Key = userId for partitioning
        kafkaTemplate.send("bets.placed", bet.userId.toString(), message)
            .whenComplete { result, ex ->
                if (ex != null) {
                    logger.error("Failed to publish bet to Kafka", ex)
                } else {
                    logger.info("Published bet ${bet.id} to Kafka")
                }
            }

        return bet
    }
}
```

### Consumer (In BetConsumer)

```kotlin
@Component
class BetConsumer(
    private val betRepository: BetRepository,
    private val userRepository: UserRepository
) {
    @KafkaListener(
        topics = ["bets.placed"],
        groupId = "bet-processor-group"
    )
    @Transactional
    fun processBet(message: BetPlacedMessage, ack: Acknowledgment) {
        try {
            // Fetch bet and user
            val bet = betRepository.findByIdempotencyKey(message.idempotencyKey)
                .orElseThrow { ... }
            val user = userRepository.findById(message.userId)
                .orElseThrow { ... }

            // Process bet
            user.deductBalance(message.amount)
            userRepository.save(user)

            bet.accept()
            betRepository.save(bet)

            // Acknowledge message (remove from queue)
            ack.acknowledge()

        } catch (e: Exception) {
            // Don't acknowledge - message will be redelivered
            logger.error("Error processing bet", e)
        }
    }
}
```

## Kafka vs Traditional Message Queues

### RabbitMQ (Traditional Queue)

```
Producer → Queue → Consumer
           [M1]
           [M2]
           [M3]
```

Messages are:
- Removed after consumption
- Lost if consumer crashes before processing
- Can't be replayed

### Kafka (Event Log)

```
Producer → Topic → Consumer 1
         [M1 M2 M3 M4 M5...]
                  → Consumer 2 (can read from any offset)
                  → Consumer 3 (can replay old messages)
```

Messages are:
- Retained even after consumption (configurable retention period)
- Durable (written to disk)
- Can be replayed from any point

### Comparison Table

| Feature | Kafka | RabbitMQ |
|---------|-------|----------|
| Throughput | Very High (millions/sec) | Medium (thousands/sec) |
| Message Retention | Configurable (days/weeks) | Until consumed |
| Message Replay | Yes | No |
| Message Order | Per partition | Per queue |
| Use Case | Event streaming, logs | Task queues, RPC |
| Scalability | Horizontal (partitions) | Vertical (clustered) |
| Complexity | Higher | Lower |

### When to Use Kafka

✅ **Use Kafka when you need**:
- High throughput (millions of messages/sec)
- Message replay capability
- Event sourcing or audit logs
- Multiple consumers reading same data
- Real-time streaming analytics

❌ **Don't use Kafka when you need**:
- Simple request/reply patterns
- Complex message routing (use RabbitMQ)
- Very low latency (< 10ms)
- Small scale (< 1000 msg/sec)

## Idempotency: Processing Messages Exactly Once

### The Problem

Networks are unreliable. Messages can be:
1. Delivered multiple times (consumer crash before acknowledging)
2. Delivered out of order (rare, but possible)

```
Producer sends: Bet $50
    ↓
Kafka receives: Stored successfully
    ↓
Consumer reads: Processes bet, deducts $50
    ↓
Consumer crashes before acknowledging
    ↓
Kafka redelivers: Consumer processes again, deducts another $50!
```

Result: User charged $100 for one bet!

### The Solution: Idempotency Key

```kotlin
data class Bet(
    val id: Long,
    val userId: Long,
    val amount: BigDecimal,
    val idempotencyKey: String  // ← Unique per bet
)
```

```kotlin
@Transactional
fun processBet(message: BetPlacedMessage) {
    val bet = betRepository.findByIdempotencyKey(message.idempotencyKey)
        .orElseThrow { ... }

    // Check if already processed
    if (bet.status != BetStatus.PENDING) {
        logger.info("Bet already processed, skipping")
        ack.acknowledge()
        return
    }

    // Process bet...
}
```

Now if message is delivered twice:
- First delivery: status=PENDING → process → status=ACCEPTED
- Second delivery: status=ACCEPTED → skip processing

## Error Handling & Retry Logic

### Types of Errors

#### 1. Transient Errors (Retry)

Temporary issues that might succeed on retry:
- Database connection timeout
- Network issue
- OptimisticLockException

**Strategy**: Don't acknowledge message → Kafka redelivers it

```kotlin
catch (e: OptimisticLockException) {
    logger.warn("Concurrent update, will retry")
    // Don't call ack.acknowledge()
}
```

#### 2. Permanent Errors (Don't Retry)

Errors that will always fail:
- User doesn't exist
- Invalid message format
- Business rule violation (insufficient funds)

**Strategy**: Acknowledge message → Send to Dead Letter Queue (DLQ)

```kotlin
catch (e: IllegalArgumentException) {
    logger.error("Invalid bet: ${e.message}")
    bet.reject(e.message)
    betRepository.save(bet)

    // Acknowledge (don't retry)
    ack.acknowledge()

    // Optional: Send to DLQ for manual review
    kafkaTemplate.send("bets.dlq", message)
}
```

### Dead Letter Queue (DLQ)

Messages that consistently fail go to a DLQ for manual review.

```
bets.placed → Consumer → Success → bets.processed
                ↓
              Failure (3 retries)
                ↓
           bets.dlq (manual review)
```

## Partitioning Strategy

### Why Partition by User ID?

```kotlin
kafkaTemplate.send(
    "bets.placed",
    user.id.toString(),  // ← Key determines partition
    message
)
```

**Benefits**:
1. **Ordering**: All bets from same user processed in order
2. **Consistency**: Same user's bets processed by same consumer (better caching)
3. **Parallelism**: Different users processed in parallel

### Scenario

```
User 123: Bet $10 → Bet $20 → Bet $30
User 456: Bet $15 → Bet $25

With userId partitioning:
Partition 0 (User 123): [Bet $10] → [Bet $20] → [Bet $30]
Partition 1 (User 456): [Bet $15] → [Bet $25]

Processed in order per user, but users process in parallel!
```

## Performance Tuning

### Producer Configuration

```yaml
spring:
  kafka:
    producer:
      acks: all           # Wait for all replicas (safest)
      retries: 3          # Retry on failure
      batch-size: 16384   # Batch messages for efficiency
      properties:
        enable.idempotence: true  # Exactly-once semantics
```

### Consumer Configuration

```yaml
spring:
  kafka:
    consumer:
      max-poll-records: 500        # Fetch 500 messages at once
      fetch-min-size: 1024         # Wait for 1KB before fetching
      auto-offset-reset: earliest  # Start from beginning if no offset
    listener:
      ack-mode: manual             # Manual acknowledgment
      concurrency: 3               # 3 consumer threads per partition
```

## Monitoring with Kafka UI

Access Kafka UI at: http://localhost:8090

You can:
- View topics and partitions
- See message count and throughput
- Monitor consumer lag (messages waiting to be processed)
- Inspect individual messages
- View consumer groups

## Testing Kafka

```kotlin
@SpringBootTest
@Testcontainers
class KafkaIntegrationTest {

    @Container
    val kafka = KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.0"))

    @Test
    fun `test bet processing via Kafka`() {
        // Place bet (publishes to Kafka)
        val bet = bettingService.placeBetAsync(request)

        assertEquals(BetStatus.PENDING, bet.status)

        // Wait for async processing
        await().atMost(5.seconds).until {
            val updatedBet = betRepository.findById(bet.id).get()
            updatedBet.status != BetStatus.PENDING
        }

        // Verify bet was processed
        val processedBet = betRepository.findById(bet.id).get()
        assertEquals(BetStatus.ACCEPTED, processedBet.status)
    }
}
```

## Case Study: Netflix

Netflix uses Kafka to:
- Process billions of events per day
- Track user viewing history
- Generate recommendations
- Monitor system health
- Trigger workflows

Their setup:
- 3000+ Kafka brokers
- 100,000+ topics
- 700 billion messages per day
- < 10ms latency

## Summary

- **Problem**: Blocking API responses hurt UX and scalability
- **Solution**: Asynchronous processing with Kafka
- **Benefits**: Fast API (25ms vs 310ms), scalable, reliable
- **Key Concepts**: Topics, partitions, consumer groups, offsets
- **Idempotency**: Prevent duplicate processing with unique keys
- **Error Handling**: Retry transient errors, DLQ for permanent errors
- **Partitioning**: By userId for ordering and parallelism
- **Kafka vs RabbitMQ**: Kafka for high throughput and event streaming, RabbitMQ for task queues

## Further Reading

- [Official Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)
- [Spring for Apache Kafka](https://spring.io/projects/spring-kafka)
