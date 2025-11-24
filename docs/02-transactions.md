# ACID Transactions & Concurrency Control

## The Problem: Lost Updates in Concurrent Systems

### Scenario

Imagine two users (Alice and Bob) trying to place bets simultaneously on the same user account (or a similar concurrent scenario):

```
User Balance: $100

Time  | Thread A (Bet $50)           | Thread B (Bet $60)
------|------------------------------|--------------------------------
T1    | Read balance = $100          |
T2    |                              | Read balance = $100
T3    | Validate: 100 >= 50 ✓        |
T4    |                              | Validate: 100 >= 60 ✓
T5    | Update balance to $50        |
T6    |                              | Update balance to $40 ← WRONG!
```

**Result**: User with $100 placed $110 in bets! Balance is now $40, but should have been either $50 (if A succeeded and B failed) or impossible (both shouldn't succeed).

This is called the **Lost Update Problem** - one transaction's update is "lost" when another transaction overwrites it.

## Why This Matters in Betting Platforms

1. **Financial Loss**: Platform loses money if users can bet more than they have
2. **Legal Issues**: Regulatory requirements mandate accurate balance tracking
3. **Trust**: Users lose trust if balances are incorrect
4. **Scale**: Problem amplifies with more concurrent users

During popular matches (e.g., World Cup final), you might have:
- 100,000 concurrent users
- 10,000 bets per second
- High probability of concurrent updates to same user

## Solution 1: Optimistic Locking (Used in This Project)

### How It Works

```kotlin
@Entity
class User(
    val id: Long,
    var balance: BigDecimal,

    @Version  // ← Magic annotation
    var version: Long = 0
)
```

Every time the entity is updated:
1. Version is checked against database version
2. If versions match → update proceeds, version incremented
3. If versions don't match → `OptimisticLockException` thrown

### Scenario Flow

```
User: id=1, balance=$100, version=5

Time  | Thread A (Bet $50)              | Thread B (Bet $60)
------|--------------------------------|----------------------------------
T1    | Read: balance=100, version=5   |
T2    |                                | Read: balance=100, version=5
T3    | Deduct $50: balance=50         |
T4    |                                | Deduct $60: balance=40
T5    | UPDATE users                   |
      | SET balance=50, version=6      |
      | WHERE id=1 AND version=5       |
      | → SUCCESS, 1 row updated       |
T6    |                                | UPDATE users
      |                                | SET balance=40, version=6
      |                                | WHERE id=1 AND version=5
      |                                | → FAIL, 0 rows updated
      |                                | → OptimisticLockException
```

Thread B's transaction fails because the version changed (from 5 to 6) after it read the data.

### In Our Code

```kotlin
@Transactional
fun processBet(message: BetPlacedMessage) {
    // Fetch user (with version)
    val user = userRepository.findById(message.userId)
        .orElseThrow { ... }

    try {
        // This can throw IllegalArgumentException if insufficient funds
        user.deductBalance(message.amount)

        // This can throw OptimisticLockException if version mismatch
        userRepository.save(user)

        bet.accept()
        betRepository.save(bet)

    } catch (e: OptimisticLockException) {
        // Another transaction modified user concurrently
        // Don't acknowledge Kafka message → it will be retried
        logger.warn("Concurrent update detected, will retry")
    }
}
```

### Pros & Cons

**Pros**:
- ✅ No database locks → better performance
- ✅ Better concurrency (multiple reads don't block each other)
- ✅ Simple to implement (just add @Version)
- ✅ Works well for low-to-medium contention

**Cons**:
- ❌ Failed transactions must be retried
- ❌ Can cause many retries under high contention
- ❌ Application must handle OptimisticLockException

## Solution 2: Pessimistic Locking

### How It Works

Lock the row immediately when reading it, preventing others from reading or updating until lock is released.

```kotlin
@Lock(LockModeType.PESSIMISTIC_WRITE)
@Query("SELECT u FROM User u WHERE u.id = :id")
fun findByIdWithLock(id: Long): Optional<User>
```

This generates SQL:
```sql
SELECT * FROM users WHERE id = 1 FOR UPDATE;
```

### Scenario Flow

```
Time  | Thread A (Bet $50)              | Thread B (Bet $60)
------|--------------------------------|----------------------------------
T1    | SELECT ... FOR UPDATE          |
      | → Locks row (user id=1)        |
T2    |                                | SELECT ... FOR UPDATE
      |                                | → WAITS (row locked by A)
T3    | Deduct $50: balance=50         |
T4    | UPDATE users SET balance=50    |
T5    | COMMIT → Lock released         |
T6    |                                | → Lock acquired
      |                                | Read: balance=50 (updated value)
T7    |                                | Validate: 50 >= 60 ✗
      |                                | → Reject bet (insufficient funds)
```

Thread B waits until Thread A finishes, then sees the updated balance.

### In Our Code

```kotlin
@Transactional
fun processBetWithPessimisticLock(message: BetPlacedMessage) {
    // Locks the row immediately
    val user = userRepository.findByIdWithLock(message.userId)
        .orElseThrow { ... }

    // No other transaction can modify user until this commits
    user.deductBalance(message.amount)
    userRepository.save(user)

    bet.accept()
    betRepository.save(bet)

    // Lock released on commit
}
```

### Pros & Cons

**Pros**:
- ✅ Guarantees no concurrent updates
- ✅ No OptimisticLockException to handle
- ✅ Works well for high contention
- ✅ Simpler error handling

**Cons**:
- ❌ Blocks other transactions (reduced throughput)
- ❌ Risk of deadlocks if not careful
- ❌ Can cause long wait times under high load

## When to Use Each?

| Scenario | Recommended | Why |
|----------|-------------|-----|
| Low contention (< 10 concurrent updates/second) | Optimistic | Better performance, rare conflicts |
| High contention (> 100 concurrent updates/second) | Pessimistic | Fewer retries, more predictable |
| Read-heavy workload | Optimistic | Reads don't block |
| Short transactions | Optimistic | Lock held briefly anyway |
| Long transactions | Pessimistic | Avoid wasted work from conflicts |
| Critical operations (money transfer) | Pessimistic | Guarantee success |

## ACID Properties in Detail

### Atomicity

All operations in a transaction succeed or all fail. No partial updates.

```kotlin
@Transactional
fun processBet() {
    user.deductBalance(amount)  // ← If this succeeds...
    bet.accept()                 // ← ...and this fails...
    // Both are rolled back (atomicity)
}
```

### Consistency

Database moves from one valid state to another. Constraints are never violated.

```kotlin
// Constraint: balance >= 0
user.balance = -10  // ← Would violate constraint
// Transaction fails, rolls back
```

### Isolation

Concurrent transactions don't interfere with each other.

Spring Boot default: `ISOLATION_DEFAULT` (usually READ_COMMITTED)

```kotlin
@Transactional(isolation = Isolation.SERIALIZABLE)
fun processBet() {
    // Highest isolation: transactions execute as if serial
}
```

### Durability

Once committed, data survives system failures.

```kotlin
@Transactional
fun processBet() {
    betRepository.save(bet)
    // After commit returns, bet is permanently stored
    // Survives server crash, power outage, etc.
}
```

## Testing Concurrent Updates

```kotlin
@Test
fun `test concurrent bets with optimistic locking`() {
    // Create user with $100
    val user = userRepository.save(User(balance = BigDecimal(100)))

    // Simulate 10 concurrent bets of $15 each
    val executor = Executors.newFixedThreadPool(10)
    val futures = (1..10).map {
        executor.submit {
            try {
                bettingService.placeBet(userId = user.id, amount = 15)
            } catch (e: Exception) {
                // Expected: some will fail due to OptimisticLockException
            }
        }
    }

    futures.forEach { it.get() }

    // Refresh user from database
    val updatedUser = userRepository.findById(user.id).get()

    // Verify: max 6 bets succeeded (100 / 15 = 6.66)
    val acceptedBets = betRepository.findByUserIdAndStatus(user.id, BetStatus.ACCEPTED)
    assertTrue(acceptedBets.size <= 6)

    // Verify: balance never went negative
    assertTrue(updatedUser.balance >= BigDecimal.ZERO)
}
```

## Case Study: Bet365

Bet365 processes millions of bets during major sporting events. They use:

1. **Optimistic locking** for most bets (99% of cases have low contention)
2. **Pessimistic locking** for:
   - Critical operations (withdrawals, deposits)
   - High-value bets
   - Known high-contention events (last minute of World Cup final)
3. **Queue-based processing** (like our Kafka approach) to handle bursts

## Further Reading

- [PostgreSQL Concurrency Control](https://www.postgresql.org/docs/current/mvcc.html)
- [Spring Data JPA Locking](https://docs.spring.io/spring-data/jpa/docs/current/reference/html/#jpa.locking)
- [Database Isolation Levels](https://www.postgresql.org/docs/current/transaction-iso.html)

## Summary

- **Problem**: Lost updates in concurrent systems can cause financial loss
- **Solution 1**: Optimistic locking with @Version (better performance, requires retry logic)
- **Solution 2**: Pessimistic locking with FOR UPDATE (guaranteed success, blocks other transactions)
- **Our Choice**: Optimistic locking for most bets, with comprehensive error handling
- **Key**: Choose based on expected contention level and transaction duration
