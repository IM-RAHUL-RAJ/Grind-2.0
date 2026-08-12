# Java & Microservices — Master Interview Notes

**Distributed Systems Edition · Outbox · Idempotency · Kafka · Saga · Redis · Resiliency · Observability**

---

# PART 1 — UNDERSTAND THE PROBLEM: DISTRIBUTED SYSTEMS

## 1.1 The Story That Explains Everything

Imagine you have:

```text
                 User
                  |
                  ▼
             Order Service
                  |
        ┌─────────┼─────────┐
        ▼         ▼         ▼
    Payment     Stock    Notification
    Service     Service     Service
```

The user clicks **"Place Order"**. Your first instinct might be:

1. Create order
2. Take payment
3. Reserve stock
4. Send email
5. Return success

But now ask yourself:

| Question | What it actually tests |
|---|---|
| *What happens if payment succeeds but stock reservation fails?* | Distributed transactions & Saga |
| *What happens if the order DB succeeds but Kafka publish fails?* | The **dual-write problem** & Outbox |
| *What happens if Kafka delivers the same event twice?* | **Idempotency** |
| *What happens if the Payment Service is down?* | **Circuit breakers**, timeouts, bulkheads |

> These are the exact problems Q5–Q10 of your interview set are testing. Every concept in these notes exists to answer one of those four questions.

---

# PART 2 — THE OUTBOX PATTERN

## 2.1 The Dual-Write Problem

Suppose the Order Service does this:

```java
@Transactional
public void createOrder(Order order) {

    orderRepository.save(order);

    kafkaTemplate.send("order-created", order);
}
```

You are writing to **two different systems**:

```text
MySQL                 Kafka
  |                     |
  | save order          | publish event
  |                     |
  ▼                     ▼
SUCCESS                FAILURE !!
```

Now the database says **Order 123 = CREATED**, but Kafka never received **OrderCreated(123)**. The Payment Service never learns the order was created:

```text
DB:     Order exists       ✓
Kafka:  Event missing      X
```

**This is the dual-write problem.** Two independent systems cannot be kept perfectly in sync with a normal transaction — the commit to MySQL and the send to Kafka are separate operations, and either can fail independently.

## 2.2 The Clever Solution: DB + DB

Instead of writing to **DB + Kafka**, write to **DB + DB** — both inside the **same local transaction**:

```text
Database:
  orders
  --------------------------------
  id     status
  123    CREATED

  outbox
  --------------------------------
  id       event
  evt-1    OrderCreated(123)
```

```java
@Transactional
public void createOrder(Order order) {

    orderRepository.save(order);

    outboxRepository.save(
        new OutboxEvent(
            "evt-1",
            "OrderCreated",
            order.getId()
        )
    );
}
```

```text
              ONE DB TRANSACTION
                     |
          ┌──────────┴──────────┐
          ▼                     ▼
     orders table          outbox table
     Order 123             evt-1
          │                     │
          └─────────┬───────────┘
                    │
                  COMMIT
```

**Either both succeed ✓ or both roll back X.** That's the whole idea — the event is now *durable* inside your own database.

## 2.3 The Outbox Relay

But wait — **the event is still not in Kafka!** That's exactly what the **Outbox Relay** does.

```text
             MySQL
               |
       ┌───────┴────────┐
       │               │
    orders           outbox
                       |
                       ▼
                 Outbox Relay
                       |
                       ▼
                     Kafka
                       |
                       ▼
                Payment Service
```

The relay continuously asks: *"Give me all unsent outbox events."*

```text
evt-1
   ↓
publish to Kafka
   ↓
success
   ↓
mark outbox event as sent
```

```text
outbox
  event_id   event              sent
  -------------------------------------
  evt-1      OrderCreated       true
  evt-2      OrderCreated       false
```

## 2.4 CRITICAL: Outbox does NOT mean "exactly once"

> **This is an important correction many people miss.**

Suppose:

```text
Relay reads evt-1
      ↓
publishes to Kafka ✓
      ↓
!! crashes BEFORE marking DB row sent
```

When it comes back, `evt-1` still says `sent = false`. So it publishes **again**:

```text
Kafka receives:
   evt-1
   evt-1
```

Therefore:

> **Outbox solves the *lost-event* problem, but can produce *duplicate* events.**

And that's why you need idempotency. Remember this chain — it's the most important connection in the whole topic:

```text
OUTBOX
  ↓
prevents lost events
  ↓
but duplicates are possible
  ↓
IDEMPOTENT CONSUMER
  ↓
makes duplicates harmless
```

---

# PART 3 — IDEMPOTENCY

## 3.1 The Problem (Before Kafka Even)

Forget Kafka for a second. Suppose you have:

```text
POST /payment
Request:
{
    "paymentId": "PAY-100",
    "amount": 1000
}
```

**First request:** `PAY-100 → Rs.1000 deducted`. But the network times out. The client thinks: *"I don't know whether payment happened."* So it retries. **`PAY-100 → Rs.1000 deducted AGAIN !!`** — the customer loses Rs.2000.

## 3.2 What "Idempotent" Actually Means

> **Performing the same operation multiple times should have the same final effect as performing it once.**

```text
SET balance = 900        ← idempotent
SET balance = 900
SET balance = 900
Final state: 900          ✓ same as doing it once

balance = balance - 100   ← NOT idempotent
balance = balance - 100
1000 → 900 → 800          X each run changes the result
```

## 3.3 The Kafka Duplicate Example (memorize this)

```text
Kafka contains:
   eventId  = EVT-42
   event    = PaymentRequested
   amount   = Rs.1000
```

```text
Kafka
  |
  ▼
Payment Service
  |
  ▼
Deduct Rs.1000
  |
  ▼
!! application crashes
  |
  ▼
offset was NOT committed
```

Kafka thinks: *"The consumer never successfully completed EVT-42."* So it sends it again:

```text
EVT-42
   ↓
Payment Service
   ↓
Deduct Rs.1000 AGAIN !!
```

## 3.4 The Fix: A processed_events Table

```text
processed_events
-------------------------
event_id       processed_at
```

```sql
INSERT INTO processed_events (event_id, processed_at)
VALUES ('EVT-42', CURRENT_TIMESTAMP)
ON CONFLICT (event_id) DO NOTHING;
```

```text
First time:  INSERT EVT-42 → Success → process payment ✓
Second time: INSERT EVT-42 → FAILS (already exists) → SKIP ✓
```

## 3.5 THE Key Detail: Same Transaction

This is the part that separates a good answer from a great one. Everything must happen in **one DB transaction**:

```java
@Transactional
@KafkaListener(topics = "payment-events")
public void consume(PaymentRequested event) {

    boolean firstTime =
        processedEventRepository.insertIfAbsent(event.eventId());

    if (!firstTime) {
        return;                     // duplicate → skip
    }

    paymentRepository.createPayment(
        event.paymentId(),
        event.amount(),
        "SUCCESS"
    );
}
```

```text
BEGIN TRANSACTION
  INSERT processed_events EVT-42
  UPDATE payment SET status = SUCCESS
COMMIT
```

**Case 1 — crash BEFORE commit:**

```text
INSERT processed_events
UPDATE payment
      !! CRASH
      ↓
   ROLLBACK
Both disappear → next delivery treats EVT-42 as new → SAFE ✓
```

**Case 2 — crash AFTER commit (but before Kafka offset commit):**

```text
COMMIT ✓
      !! crash before Kafka offset commit
Kafka sends EVT-42 again
But: processed_events already has EVT-42
      ↓
   SKIP → SAFE ✓
```

That's the beauty:

```text
             Kafka
               |
               ▼
          EVT-42 arrives
               |
               ▼
       ┌───────────────────┐
       │ DB TRANSACTION    │
       │ insert event ID   │
       │ update business   │
       │ data              │
       └─────────┬─────────┘
                 |
              COMMIT
                 |
        ┌────────┴─────────┐
        │                  │
      First             Duplicate
        │                  │
        ▼                  ▼
     Process              Skip
        │                  │
        └────────┬─────────┘
                 ▼
          commit Kafka offset
```

### >> The interview sentence

> *"Because Kafka provides at-least-once delivery, I make consumers idempotent using a unique event ID and persist the idempotency record in the same database transaction as the business update."*

That is a **very strong SDE-2 answer.**

## 3.6 Bonus: Natural / Business-Key Idempotency

Sometimes you don't need a separate table — the business key is enough:

```text
payments
--------------------------
payment_id UNIQUE     ← the constraint IS the idempotency
amount
status

First delivery:  INSERT PAY-100  → success
Second delivery: INSERT PAY-100  → fails on UNIQUE → catch & skip
```

---

# PART 4 — KAFKA: AT-LEAST-ONCE & ORDERING

## 4.1 The Offset (in the simplest possible terms)

```text
Kafka has:
  Message 1
  Message 2
  Message 3
  Message 4
  Message 5
```

The consumer tracks: *"I successfully processed up to message 4."* — **that's the offset.**

```text
Consumer receives message 5
       ↓
processes message 5
       ↓
!! crashes
       ↓
offset still says 4
```

When the consumer restarts: *"Last confirmed = 4. Here is message 5 again."*

```text
Message 5
Message 5        ← at-least-once delivery
```

## 4.2 Why Not Commit BEFORE Processing?

| Strategy | Flow | Result |
|---|---|---|
| **Commit AFTER processing** | receive → process → crash-before-commit | No loss, **possible duplicate** = **AT-LEAST-ONCE** ✓ |
| **Commit BEFORE processing** | receive → commit → process → crash | Possible loss, no redelivery = **AT-MOST-ONCE** X |

```text
Commit AFTER processing
        ↓
    No loss
        ↓
    Possible duplicate
        ↓
    AT-LEAST-ONCE

Commit BEFORE processing
        ↓
    Possible loss
        ↓
    No redelivery
        ↓
    AT-MOST-ONCE
```

> **Most business systems prefer: at-least-once + idempotent consumers** — duplicate processing is generally easier to handle than *lost* business events.

## 4.3 Ordering: The Partition Key

Account `ACC-100` receives:

```text
1. DEPOSIT  Rs.100
2. WITHDRAW Rs.50
3. DEPOSIT  Rs.200
```

Kafka guarantees ordering **within a partition**. So use the entity id as the **key**:

```java
producer.send(
    new ProducerRecord<>(
        "account-events",
        accountId,     // key = ACC-100
        event
    )
);
```

```text
Partition 0
----------------
ACC-100 DEPOSIT
ACC-100 WITHDRAW
ACC-100 DEPOSIT     ← order preserved for this account
```

Another account (`ACC-200`) can go to a different partition. The rule:

> **Kafka guarantees ordering per partition, not globally.**

---

# PART 5 — SAGA PATTERN

## 5.1 The Problem Saga Solves

Outbox solves: *"How do I reliably publish an event after changing my DB?"*

Saga solves a different problem: *"How do I handle a business transaction spanning multiple services?"*

```text
Order
  ↓
Payment
  ↓
Inventory
  ↓
Shipping

Order created       ✓
Payment successful  ✓
Inventory reserve   X
```

You **cannot** simply `ROLLBACK EVERYTHING` — these are separate databases. **Payment DB already committed.**

## 5.2 Saga Says: Compensate

Instead of rollback, execute a **compensating transaction**:

```text
Create Order
     ↓
Payment Rs.1000
     ↓
Reserve Stock
     ↓
FAILED X
     ↓
Refund Rs.1000      ← compensation
     ↓
Cancel Order      ← compensation
```

### Important: Compensation ≠ Rollback

> **Rollback** is a database concept — the DB literally reverses the transaction.
> **Compensation** is a business operation that *semantically undoes* a previous action (e.g., *Charge Rs.1000* → compensate with *Refund Rs.1000*). It's a NEW operation, not an undo.

## 5.3 The Most Important Distinction — memorize this table

| Problem | Pattern |
|---|---|
| DB updated but event lost | **Outbox** |
| Event delivered twice | **Idempotency** |
| Multiple services must complete a business workflow | **Saga** |
| Downstream service is failing | **Circuit Breaker** |
| Cache has old data | **Cache invalidation** |

## 5.4 Choreography vs Orchestration

```text
CHOREOGRAPHY — no central controller, everyone reacts to events
Order Service ──OrderCreated→  Payment Service ──PaymentCompleted→ 
Inventory Service ──StockReserved→  Shipping Service

ORCHESTRATION — one coordinator drives everything
             Saga Orchestrator
              /      |       \
             ↓       ↓        ↓
          Order   Payment   Inventory
```

| | Choreography | Orchestration |
|---|---|---|
| **Controller** | None | Saga orchestrator |
| **Communication** | Events | Commands/events |
| **Coupling** | Lower | More centralized |
| **Visibility** | Harder | Easier |
| **Simple workflow** | Excellent | Can be overkill |
| **Complex workflow** | Gets messy | Better |
| **Compensation** | Services react to failure events | Orchestrator tells services to compensate |
| **Debugging** | Harder | Easier |
| **Central component** | No | Yes |

> **Easy way to remember:** *Choreography = everyone dances to the music they hear. Orchestration = one conductor tells everyone what to play.*

> **Interview answer:** *"For simple event-driven workflows I prefer choreography because services stay loosely coupled. For complex multi-step workflows with many dependencies and compensations, I'd use orchestration because the workflow becomes explicit and easier to monitor and recover."*

*(Full worked examples with code for both are in Part 7.)*

---

# PART 6 — RESILIENCY: TIMEOUT, RETRY, CIRCUIT BREAKER, BULKHEAD

## 6.1 The Problem: Cascading Failure

```text
Order Service
     |
     ▼
Payment Service  ← becomes slow

Every order request waits: 5s, 5s, 5s...
Soon 1000 threads are waiting → Order Service becomes unhealthy
      ↓
Gateway overloaded → ENTIRE system degraded
```

## 6.2 The Four Tools

```text
TIMEOUT         = "How long am I willing to wait?"
RETRY           = "The call failed. Should I try again?"
CIRCUIT BREAKER = "This service keeps failing. Stop calling it for a while."
BULKHEAD        = "Isolate resources so one failure can't consume everything."
```

### How they work together

```text
             API call
                |
             Timeout
                |
             Failure
                |
              Retry
                |
             Failure
                |
        Circuit Breaker
                |
             OPEN !!
```

- **Retry:** transient failures only. `HTTP 500 / network timeout → retryable`; `HTTP 400 invalid request → don't retry`. Use **exponential backoff + jitter**.
- **Circuit breaker:** CLOSED (calls allowed) → failures rise → **OPEN** (blocked, use fallback) → after a wait → **HALF-OPEN** (try a few) → success → CLOSED, failure → OPEN.

```text
CLOSED  → calls allowed
OPEN    → !! blocked + fallback
HALF-OPEN → probe a few requests → success→CLOSED / fail→OPEN
```

### Why retry + circuit breaker together can be dangerous

```text
1000 requests × 3 retries each = 3000 requests at a broken service !!
```

> **Retry should be bounded and use exponential backoff/jitter, while the circuit breaker stops repeated calls when failure persists.**

### Bulkhead (the ship analogy)

```text
┌──────────┬──────────┬──────────┐
│ Payment  │ Search   │ Profile  │
│ Threads  │ Threads  │ Threads  │
│ (max 20) │ (max 30) │ (max 20) │
└──────────┴──────────┴──────────┘

Payment goes crazy → max 20 threads → Search & Profile survive ✓
```

> The complete interview combination: **Timeout → limit waiting time · Retry → try again · Circuit Breaker → stop calling a failing service · Bulkhead → isolate resources.**

---

# PART 7 — SAGA DEEP DIVE: CHOREOGRAPHY VS ORCHESTRATION (WITH CODE)

*Consistent example throughout: Rahul orders an iPhone for Rs.80,000 — Order → Payment → Inventory → Shipping.*

## 7.1 Why `@Transactional` Can't Save You

```java
@Transactional                     // X WRONG — this does NOT span services
public void placeOrder() {
    orderDB.save();                 // DB 1
    paymentDB.save();               // DB 2 (different service, different DB)
    inventoryDB.save();             // DB 3
    shippingDB.save();              // DB 4
}
```

> `@Transactional` only guarantees a transaction within the transaction manager/resources you're actually participating in. It does **not** magically make four independent service databases one ACID transaction.

## 7.2 Choreography — The Success Flow

**Nobody is the boss. Services react to events.**

```text
Order Service ──OrderCreated→  Payment Service ──PaymentCompleted→ 
Inventory Service ──StockReserved→  Shipping Service
```

**Order Service:**

```java
@Transactional
public void createOrder(OrderRequest request) {

    Order order = orderRepository.save(
        new Order(request.productId(), request.amount())
    );

    outboxRepository.save(
        new OutboxEvent(
            UUID.randomUUID(),
            "ORDER_CREATED",
            order.getId()
        )
    );
}
```

The outbox publishes:

```json
{
  "eventId": "evt-101",
  "type": "ORDER_CREATED",
  "orderId": "ORD-1",
  "correlationId": "CORR-99"
}
```

**Payment Service listens:**

```java
@KafkaListener(topics = "order-events")
public void handleOrderCreated(OrderCreatedEvent event) {

    paymentService.charge(event.orderId(), 80000);

    kafkaTemplate.send("payment-events",
        new PaymentCompletedEvent(event.orderId(), event.correlationId()));
}
```

**Inventory Service listens:**

```java
@KafkaListener(topics = "payment-events")
public void handlePaymentCompleted(PaymentCompletedEvent event) {

    inventoryService.reserve(event.orderId());

    kafkaTemplate.send("inventory-events",
        new StockReservedEvent(event.orderId(), event.correlationId()));
}
```

**Shipping Service listens:**

```java
@KafkaListener(topics = "inventory-events")
public void handleStockReserved(StockReservedEvent event) {
    shippingService.createShipment(event.orderId());
}
```

```text
Order → Payment → Inventory → Shipping      (no central controller)
```

## 7.3 Choreography — Failure & Compensation Code

Suppose Inventory fails (out of stock) after payment already succeeded.

**Inventory Service catches and publishes a failure event:**

```java
@KafkaListener(topics = "payment-events")
public void reserveStock(PaymentCompletedEvent event) {

    try {
        inventoryService.reserve(event.orderId());
        publish(new StockReservedEvent(event.orderId(), event.correlationId()));

    } catch (InsufficientStockException ex) {
        publish(new StockReservationFailedEvent(event.orderId(), event.correlationId()));
    }
}
```

**Payment Service listens for the failure and refunds:**

```java
@KafkaListener(topics = "inventory-events")
public void handleStockFailure(StockReservationFailedEvent event) {

    paymentService.refund(event.orderId());   // ← compensating action
    publish(new PaymentRefundedEvent(event.orderId(), event.correlationId()));
}
```

**Order Service listens and cancels:**

```java
@KafkaListener(topics = "payment-events")
public void handleRefund(PaymentRefundedEvent event) {
    orderService.cancel(event.orderId());     // ← compensating action
}
```

```text
                 SUCCESS
Order ──→  Payment ──→  Inventory ──→  Shipping

                 FAILURE
Order ──→  Payment ──→  Inventory X
                  ▲             |
                  |             ▼
                  └────── Refund Payment
                             |
                             ▼
                        Cancel Order
```

> Compensation in choreography = each service reacts to a *failure event* and fires its own compensating action.

## 7.4 Orchestration — The Coordinated Flow

**One central coordinator controls everything.**

```text
                 Saga Orchestrator
                  /      |       \
                 ↓       ↓        ↓
             Order    Payment   Inventory
                                    |
                                    ↓
                                 Shipping
```

**Simple version (concept only):**

```java
@Service
public class OrderSagaOrchestrator {

    public void execute(String orderId) {

        try {
            orderClient.createOrder(orderId);
            paymentClient.charge(orderId);
            inventoryClient.reserve(orderId);
            shippingClient.ship(orderId);

        } catch (InventoryException e) {
            paymentClient.refund(orderId);   // ← compensate
            orderClient.cancel(orderId);     // ← compensate
        }
    }
}
```

> Production systems shouldn't rely on one synchronous method — the coordinator persists Saga state and drives commands/events so it can survive crashes and retries.

**Production-grade version — durable Saga state:**

```text
saga_instance
------------------------------------------------
saga_id     order_id     state
SAGA-1      ORD-1        PAYMENT_COMPLETED
```

```java
@Transactional
public void paymentCompleted(String sagaId) {

    sagaRepository.updateState(sagaId, "PAYMENT_COMPLETED");

    commandBus.send(new ReserveStockCommand(...));   // next step
}
```

```text
!! Orchestrator crashes
   ↓
restarts → DB says SAGA-1 → PAYMENT_COMPLETED
   ↓
"I need to continue from Inventory."    ← recoverable
```

---

# PART 8 — REDIS & THE CACHE PROBLEMS

## 8.1 Cache-Aside (Lazy Loading) — The Baseline

```text
First request:
Application → Redis → MISS X → MySQL → data → Redis
   (user:100 → Rahul, TTL = 10 min)

Next request:
Application → Redis → HIT ✓ → return  (no DB call)
```

## 8.2 Cache Invalidation on Write — Why DELETE, Not Update

```text
DB: Rahul → user changes name → DB = "Rahul Raj"
   ↓
DELETE Redis key

Next GET: Redis MISS → DB → "Rahul Raj" → Redis updated
```

**Why delete instead of update?**

```text
Thread A → reads old value from DB
Thread B → updates DB
Thread B → deletes Redis
Thread A → writes OLD value into Redis   ← stale data again (race!)
```

> **Default for interviews:** *DB first → invalidate cache → TTL as a safety net.*

## 8.3 Redis Rate Limiting — The Real Race

Suppose the limit is **10 requests/minute**, and two servers receive requests simultaneously.

**Bad implementation (read-then-write):**

```text
GET count          ← 9
if count < 10: SET count = count + 1

Server A → GET 9
Server B → GET 9
Both think 9 < 10 → both increment → 11 requests !!
```

**Redis `INCR` is atomic:**

```text
Request 1:  9 → 10
Request 2:  10 → 11    ← only one crosses the limit
```

```java
Long count = redisTemplate.opsForValue()
        .increment("rate:user:42");
if (count == 1L) {
    redisTemplate.expire("rate:user:42", 60, TimeUnit.SECONDS);
}
if (count > 10) { throw new RateLimitExceededException(); }
```

> **The point isn't the Java code — it's that multiple application instances need ONE shared, atomic counter. That's why Redis.**

## 8.4 The Three Cache Disasters — The Most Confused Topic

### A. Cache Stampede — ONE hot key expires, crowd hits DB

```text
Product ID = IPHONE-17
Redis: product:iphone17 → EXPIRED
10,000 users request it at once

              Redis
                |
          MISS MISS MISS
          MISS MISS MISS
                |
                ▼
              MySQL   ← 10,000 requests !!
```

```java
Product product = redis.get(key);
if (product == null) {          // ← ALL 1000 requests see null
    product = database.findProduct(id);
    redis.set(key, product);    // ← ALL 1000 hit the DB
}
```

**Solution — distributed lock (only one rebuilds):**

```java
public Product getProduct(String id) {

    String key = "product:" + id;

    Product cached = redis.get(key);
    if (cached != null) return cached;

    if (redis.tryLock("lock:" + key, 5, TimeUnit.SECONDS)) {
        try {
            cached = redis.get(key);          // double-check!
            if (cached != null) return cached;

            Product product = database.findById(id);
            redis.set(key, product, 10, TimeUnit.MINUTES);
            return product;

        } finally {
            redis.unlock("lock:" + key);
        }
    }

    Thread.sleep(50);            // someone else is rebuilding
    return getProduct(id);       // recurse & retry
}
```

**Other solutions:** TTL jitter, background refresh, request coalescing.

### B. Cache Penetration — the data DOESN'T EXIST

```text
GET /products/999999999  → DB: no such product → nothing to cache
GET /products/999999999  → Redis MISS → DB → NOT FOUND → repeat × 1,000,000
```

**Attacker sends millions of invalid IDs → DB melts.**

**Solution 1 — cache negative results:**

```text
product:999999 → NULL (TTL 60s)   → next request returns 404, no DB call
```

**Solution 2 — Bloom filter:**

```text
             Bloom Filter
                  |
          "Could ID exist?"
             /       \
           NO        MAYBE
           |           |
          404         Redis → DB
```

> Bloom filters have **false positives but no false negatives**: *NO → definitely absent; YES → maybe present.*

### C. Cache Avalanche — MANY keys expire together

```text
product:1 → TTL 10 min
product:2 → TTL 10 min
...1,000,000 keys loaded at 10:00 AM
        ↓
10:10 AM → 1,000,000 keys expire → massive MISS → DB overloaded !!
```

**Solutions:** TTL jitter, cache warming before traffic spikes, layered cache (CDN → Redis → DB), rate limiting / load shedding.

### The three disasters — memorize

| Problem | What happens | Example | Main solution |
|---|---|---|---|
| **Stampede** | Same key expires, many requests rebuild it | iPhone page expires, 10k users hit it | Lock / single-flight / jitter |
| **Penetration** | Requested data doesn't exist | `/product/999999` repeatedly | Negative cache / Bloom filter |
| **Avalanche** | Many keys expire/fail together | 1M keys expire at once | TTL jitter / warming / layered cache |

> **Memory hook:** STAMPEDE = a crowd attacking ONE door. AVALANCHE = MANY doors collapse at once.

---

# PART 9 — PERFORMANCE & OBSERVABILITY

## 9.1 The Real Engineering Process

Don't memorize "use Redis, JMeter, HPA". The process is:

```text
          API is slow
               |
               ▼
         Measure first
               |
     ┌─────────┼─────────┐
     ▼         ▼         ▼
    CPU       DB        Network
     |         |          |
   JFR       EXPLAIN     tracing
     |         |
     ▼         ▼
   hotspot   slow query
     |         |
     └────┬────┘
          ▼
         Fix
          |
          ▼
       Load test
          |
          ▼
       Measure again
```

> **Senior thinking:** *"I first identify whether the bottleneck is CPU, database, network, lock contention, or downstream latency. Then I optimize based on evidence."*

## 9.2 DTOs Instead of Entities

Returning JPA entities in responses leaks your DB schema and wastes bandwidth:

```text
X WRONG:  select * from user → sends passwordHash, createdAt, lazy relations
✓ RIGHT:  entity (internal) → Service maps → DTO (public contract)
```

```java
public record UserDto(Long id, String name, String email) {}

// fetch only needed columns via projection:
// SELECT new UserDto(u.id, u.name, u.email) FROM User u WHERE u.id = ?1
```

**Why it helps performance:** smaller payloads, no accidental lazy-loading (N+1), and the DB only reads the columns you need.

## 9.3 Load Testing (k6)

```javascript
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  stages: [
    { duration: '1m', target: 100 },   // ramp up
    { duration: '3m', target: 100 },   // hold
    { duration: '1m', target: 0 }      // ramp down
  ],
  thresholds: { http_req_failed: ['rate<0.01'] }
};

export default function () {
  check(http.get('https://api.example.com/orders'), { '200': r => r.status === 200 });
}
```

Find the **knee** (breaking point) in the ramp-up curve, then profile to find *why*, fix, re-run.

## 9.4 HPA — How Auto-Scaling Works

```text
Control Plane
  └─ HPA: desiredPods = ceil(currentMetric ÷ targetMetric × currentPods)
        │
        ▼ "scale to 8"
ReplicaSet → 8 pods
        │
        ▼
ALB / Service routes traffic to HEALTHY pods only
```

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: { name: orders-api }
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: orders-api }
  minReplicas: 3
  maxReplicas: 20
  metrics:
    - type: Resource
      resource: { name: cpu, target: { type: Utilization, averageUtilization: 60 } }
  behavior:
    scaleDown: { stabilizationWindowSeconds: 300 }   # don't thrash
```

## 9.5 Readiness vs Liveness — memorize this

| | Readiness Probe | Liveness Probe |
|---|---|---|
| Question | *"Can this pod receive traffic?"* | *"Is this application fundamentally stuck?"* |
| On failure | Pod **removed from load balancer** | Pod is **restarted** by Kubernetes |
| Example | App alive but DB connection not ready | Process alive but app completely hung |

> **READINESS = should I send traffic here? · LIVENESS = should I restart this pod?**

## 9.6 Java Profiling (JFR / async-profiler)

```text
"API is slow"
   ├─ CPU-bound?  → async-profiler flame graph → "40% in toString()"
   ├─ Memory/GC?  → JFR GC events + heap dump → "class eating 2GB"
   ├─ Blocked on DB? → slow-query log + EXPLAIN → missing index
   └─ Lock contention? → JFR Thread Blocked → synchronized hot path
```

```bash
./async-profiler -d 60 -f /tmp/profile.html $(pgrep -f orders-api)
jcmd <pid> JFR.start duration=60s filename=flight.jfr   # open in JDK Mission Control
```

| Symptom (from JFR) | Tuning | Flag |
|---|---|---|
| Too many Full GCs | Raise heap | `-Xmx4g` |
| Long pauses, heap fine | Configure GC | `-XX:+UseZGC` / `-XX:MaxGCPauseMillis=200` |
| Metaspace errors | Raise metaspace | `-XX:MaxMetaspaceSize=512m` |

> **One-liner:** *"I never tune the JVM blindly — I profile first with async-profiler/JFR, find the hotspot with evidence, fix the code or DB, and only then adjust GC/heap flags."*

---

# PART 10 — CORRELATION IDs & TRACING

## 10.1 The Idea

```text
POST /orders → correlationId = CORR-123
   ↓
API Gateway → Order Service → Kafka → Payment → Inventory → Shipping
Every log contains: correlationId=CORR-123

Production breaks → search "CORR-123" → see the ENTIRE request journey
```

## 10.2 Setting it in Spring Boot

```java
@Component
public class CorrelationIdFilter extends OncePerRequestFilter {

    private static final String HEADER = "X-Correlation-Id";

    @Override
    protected void doFilterInternal(HttpServletRequest request,
            HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {

        String correlationId = request.getHeader(HEADER);
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = UUID.randomUUID().toString();
        }

        MDC.put(HEADER, correlationId);
        response.setHeader(HEADER, correlationId);

        try {
            filterChain.doFilter(request, response);
        } finally {
            MDC.remove(HEADER);      // ← critical!
        }
    }
}
```

**Why `MDC.remove()`?** Thread pools reuse threads. Thread-10 handles Request A then Request B. Without cleanup, Request A's ID leaks into B's logs.

## 10.3 Propagating via WebClient

```java
webClient.post()
    .uri("http://payment-service/pay")
    .header("X-Correlation-Id", MDC.get("X-Correlation-Id"))
    .bodyValue(request)
    .retrieve()
    .bodyToMono(PaymentResponse.class);
```

## 10.4 Propagating via Kafka

```java
ProducerRecord<String, Object> record =
        new ProducerRecord<>("order-events", event);

record.headers().add(
    "X-Correlation-Id",
    correlationId.getBytes(StandardCharsets.UTF_8)
);
kafkaTemplate.send(record);
```

```java
@KafkaListener(topics = "order-events")
public void consume(ConsumerRecord<String, OrderEvent> record) {

    String correlationId = new String(
        record.headers().lastHeader("X-Correlation-Id").value(),
        StandardCharsets.UTF_8);

    MDC.put("X-Correlation-Id", correlationId);
    try {
        orderService.process(record.value());
    } finally {
        MDC.remove("X-Correlation-Id");
    }
}
```

Your logs now trace a full Saga:

```text
CORR-123
├── API Gateway — request received
├── Order Service — order created
├── Payment Service — payment initiated
├── Inventory Service — stock reservation FAILED
├── Payment Service — refund initiated
└── Order Service — order cancelled
```

## 10.5 Correlation ID vs Trace ID

| | Correlation ID | Trace ID |
|---|---|---|
| Scope | Application/business-level | Tracing infrastructure (OpenTelemetry) |
| Purpose | Connect logs/events of one business workflow | Visualize spans: Gateway → Order → Payment → DB → Kafka |

> **Strong answer:** *"In modern systems I'd use OpenTelemetry/W3C trace context for distributed tracing and keep a business correlation ID for workflow-level correlation."*

---

# PART 11 — THE GRAND ARCHITECTURE & INTERVIEW MENTAL MAP

## 11.1 Everything Connects Into One Picture

```text
                         USER
                           |
                           ▼
                    API GATEWAY          ← Auth · Rate Limit (Redis) · Correlation ID
                           |
                           ▼
                     ORDER SERVICE
                      /          \
                     /            \
                  MySQL          Redis
                    |
              ┌─────┴─────┐
              │           │
            Order       Outbox
                          |
                          ▼
                        KAFKA          ← at-least-once
                          |
              ┌───────────┼───────────┐
              ▼           ▼           ▼
           Payment     Inventory    Audit
              |           |
              └─────┬─────┘
                    |
                 SAGA              ← failure → COMPENSATION
                    |
          ┌─────────┴─────────┐
          ▼                   ▼
       Refund              Cancel
       Payment              Order
```

**Resilience ring:** Timeout → Retry + backoff → Circuit Breaker → Bulkhead
**Reliability ring:** Outbox → at-least-once → idempotent consumer
**Performance ring:** Redis caching (stampede/penetration/avalanche), DB indexes, async Kafka, HPA, load testing, JFR
**Observability ring:** Correlation ID / Trace ID across Gateway → Order → Payment → Inventory → Shipping

## 11.2 The Interview Mental Map

| If they ask… | Say… |
|---|---|
| *"How do you maintain consistency?"* | *"Within a service I use a local ACID transaction. Across services I prefer eventual consistency using Outbox and Saga, with idempotent consumers."* |
| *"How do you prevent lost events?"* | *"I use the Outbox pattern — the business update and event record are committed in the same local transaction. A relay publishes the outbox event to Kafka."* |
| *"What if the event is published twice?"* | *"The consumer is idempotent. I use a unique event ID and persist the processed-event record in the same transaction as the business update."* |
| *"Why duplicate Kafka messages?"* | *"Kafka commonly operates with at-least-once delivery. If the consumer processes a message but crashes before committing its offset, Kafka redelivers it."* |
| *"What if payment succeeds but inventory fails?"* | *"That's a distributed transaction, so I wouldn't roll back the payment DB remotely. I'd use a Saga and execute a compensating action such as refunding the payment."* |
| *"Kafka or REST?"* | *"REST for synchronous request-response where the caller needs an immediate result. Kafka for asynchronous events where I want decoupling, buffering, fan-out, and replay."* |
| *"Kafka or SQS?"* | *"Kafka when I need an event stream, multiple independent consumers, retention and replay. SQS when I primarily need a distributed work queue where workers compete to process tasks."* |
| *"How do you handle a failing downstream service?"* | *"I combine a bounded timeout, limited retries with exponential backoff, and a circuit breaker. Bulkheads isolate resources so one failing dependency can't exhaust the whole service."* |
| *"How do you handle Redis consistency?"* | *"Cache-aside: read Redis first, fall back to DB on a miss, and after a DB write I invalidate the cache. TTL provides a bounded safety net for stale data."* |

## 11.3 The 10-Second Cheat Sheet

```text
OUTBOX       DB + EVENT → same local transaction → no lost event
IDEMPOTENCY  same event twice → process once (unique event ID)
KAFKA        at-least-once → may duplicate · partition key → per-entity order
SAGA         multiple services → eventual consistency → failure → compensation
CACHE-ASIDE  Redis → miss → DB → Redis · write → DB → invalidate Redis
TIMEOUT      how long will I wait?
RETRY        should I try again?
CIRCUIT      should I stop calling the broken service?
BULKHEAD     how do I isolate resources?
HPA          traffic/metrics ↑ → pods ↑
READINESS    should traffic come here?
LIVENESS     should Kubernetes restart me?
```

### And the single most important chain from everything:

```text
DB update + Kafka event
        ↓
      OUTBOX
        ↓
reliable event publication
        ↓
      KAFKA
        ↓
at-least-once delivery
        ↓
duplicate possible
        ↓
   IDEMPOTENCY
        ↓
safe processing
```

Then, if that event is part of a multi-service business workflow:

```text
ORDER → PAYMENT → INVENTORY → SHIPPING
                 ↓
               SAGA
                 ↓
       failure → COMPENSATION
```

> **That is the core mental model. Understand the chain — don't just memorize it.**

---

*Notes compiled for Java/backend SDE interviews · Distributed Systems Edition*
