# Set 1 — Java/Backend Interview Answers

> Generic, role-based answers. Replace `[X]` placeholders with your own real numbers/examples before the interview.
> Use the **"TL;DR"** line to open, then expand with the **details** below it.

---

## Q1. How did you manage the migration process from a legacy application to modern technologies?

**TL;DR:** I used a phased, parallel-run strategy — assess → containerize → migrate data → migrate apps → decommission, with validation and rollback at every stage.

**Details:**
The pattern I follow for any migration:

1. **Assessment & inventory** — catalogued all jobs/applications, their dependencies, data flows, and owners before touching anything.
2. **Data migration first** — moved data to the modern target store and validated row counts, checksums, and sample queries before moving workloads.
3. **Re-platforming, not rewriting** — containerized existing apps (Docker) and orchestrated with Kubernetes rather than rewriting code, which cut risk massively.
4. **Parallel run / shadow execution** — ran old and new systems in parallel, compared outputs, fixed discrepancies, and only then switched traffic.
5. **Decommission** — once stable, removed the old infrastructure to free resources and reduce cost.

**Key principles to mention:** incremental migration (strangler pattern), reversible steps, automated validation, a clear rollback plan, and stakeholder communication. Quantify results where possible (space saved, cost reduced, downtime avoided).

---

## Q4. How many microservices did you create, and how do they interact with databases?

**TL;DR:** I've built/contributed to a handful of microservices (e.g., 4–6 across projects), each with its own database or schema — using the **database-per-service** pattern with async communication via a message broker.

**Details:**
Example setup from a document-processing platform I worked on:
- **Upload Service** — receives files, stores them in object storage, writes metadata + status to the database.
- **Process Service** — orchestrates validation, workflows, and business rules.
- **OCR/Classification Service** — runs recognition/classification, updates the DB, publishes a `DOCUMENT_PROCESSED` event.
- **Notification Service** and **Audit Service** — consume events; Audit writes to its own store for compliance/analytics.

**Database interaction rules I follow:**
- **Database-per-service** — services do NOT share tables; they only share data via APIs or events.
- Each service owns its schema; Redis for cache; object storage for files.
- **No direct cross-service DB calls** — that creates coupling and breaks bounded contexts.
- Use transactions *within* a service (e.g., Spring `@Transactional`) and rely on **eventual consistency** across services.

---

## Q5. How do you handle data consistency across microservices?

**TL;DR:** Distributed transactions are anti-patterns in microservices — I use **eventual consistency** with the **outbox pattern** / **saga pattern**, and idempotent consumers.

**Details:**
- **Eventual consistency** is the default — e.g., after `DOCUMENT_PROCESSED` is published, downstream services update asynchronously; short-term inconsistency is acceptable by design.
- **Outbox pattern** — when a service updates its DB, it writes an *outbox* table row in the **same local transaction**, and a relay publishes it to the broker. This guarantees the DB change and the event are **atomic** — no lost events.
- **Idempotency** — consumers must tolerate duplicate events (brokers can redeliver). I add a **unique event ID** and check before processing (e.g., `INSERT ... ON CONFLICT DO NOTHING` or a processed-events table).
- **Saga pattern** for multi-step workflows with compensation — if a later step fails, a compensating step marks the record failed/triggers retry.
- **Correlation IDs** trace a request end-to-end across services.

### Deep dive — why not just use a distributed transaction (2PC)?

Two-phase commit (2PC) locks tables across multiple databases and becomes a single point of failure and a bottleneck at scale:

```text
              X TWO-PHASE COMMIT (2PC) — bad in microservices
┌─────────────┐      ┌─────────────┐      ┌─────────────┐
│ Order Svc   │      │ Payment Svc │      │ Stock Svc   │
│  DB A       │      │  DB B       │      │  DB C       │
└──────┬──────┘      └──────┬──────┘      └──────┬──────┘
       │    PREPARE (lock)   │    PREPARE (lock)  │
       └─────────────>───────┴─────────────>──────┘
       │                    COMMIT                 │
       <─────────────>───────<─────────────>───────┘
  X Locks everything X One slow DB blocks all X Not resilient
```

### Deep dive — the Outbox pattern (DB + event are atomic)

The core problem: *"update the database"* and *"publish to Kafka"* are two separate operations. If the DB commit succeeds but Kafka publish crashes (or vice versa), you have a lost event / inconsistent data.

The outbox pattern makes them **one atomic unit**:

```text
                    ✓ OUTBOX PATTERN (atomic = no lost events)
┌────────────────────────────  Order Service  ───────────────────────────┐
│                                                                        │
│  HTTP request "create order"                                           │
│       │                                                                │
│       ▼                                                                │
│  ┌─ ONE LOCAL TRANSACTION (@Transactional) ─────────────────────────┐  │
│  │  1. INSERT INTO orders (...)         ── business data            │  │
│  │  2. INSERT INTO outbox (id, event,  ── the event, same tx       │  │
│  │             created_at)                                          │  │
│  └───────────────────────────────────┬──────────────────────────────┘  │
│                                      │  commits BOTH together          │
│                                      ▼                                 │
│   ┌────────────────────────────┐    ┌──────────────────────────┐      │
│   │ DB: orders table           │    │ DB: outbox table         │      │
│   │ (order data)               │    │ (pending events)         │      │
│   └────────────────────────────┘    └─────────────┬────────────┘      │
│                                                   │                   │
│   Outbox Relay (poll or CDC / Debezium)           │                   │
│   reads NEW rows from outbox ─────────────────────┤                   │
│   publishes event "OrderCreated" to Kafka         │                   │
│   marks outbox row as sent (idempotent publish)   ▼                   │
│                          ┌───────────────────────┴────────┐           │
│                          │          KAFKA topic           │           │
│                          │      order-events              │           │
│                          └───────────────────────┬────────┘           │
│                                                  ▼                   │
│                                    Payment Svc consumes event        │
└──────────────────────────────────────────────────────────────────────┘
```

**Key insight:** order #2 (the event) is in the **same transaction** as order #1 (the data). If either fails, both roll back. The relay guarantees the event eventually reaches Kafka, and `SET sent = true WHERE id = ? AND sent = false` makes publishing idempotent.

**Why it matters in an interview:** this is THE answer to "how do you guarantee events aren't lost when writing to DB + publishing to a broker?" — the 2PC alternative is the trap answer.

### Deep dive — Saga pattern (multi-step with compensation)

```text
                    ✓ SAGA PATTERN — order flow with compensation
┌────────────┐   ┌─────────────┐   ┌───────────┐   ┌─────────────┐
│ Order Svc  │──>│ Payment Svc │──>│ Stock Svc │──>│ Shipment Svc│
│ Create     │   │ Debit       │   │ Reserve   │   │ Dispatch    │
│ Order      │   │ Amount      │   │ Stock     │   │             │
└─────┬──────┘   └──────┬──────┘   └─────┬─────┘   └──────┬──────┘
      │                 │                │                │
      │   STEP 2 FAILS ▼                │                │
      │                 ▼                │                │
      │        Compensation:             │                │
      │        Refund payment            │                │
      │        (compensating action)     │                │
      ▼                 ▼                │                │
   Order marked CANCELLED, event published to Kafka        │
      │                 │                │                │
      └─────────────────┴────────────────┴────────────────┘
```

**Choreography (my default):** each service publishes an event after doing its step; the next service reacts; on failure, a *compensating* event is fired (refund → restock). No central orchestrator = no single point of failure, but harder to see the whole flow — that's what **correlation IDs** fix.

**Orchestration (when flow must be controlled):** a single `Saga Coordinator` tells each service what to do and calls compensation on failure. Easier to manage, but the coordinator is a bottleneck.

| Pattern | Use when | Downside |
|---|---|---|
| 2PC | Never at scale | Locks, single point of failure |
| Outbox | Must not lose events | Needs a relay (poll/Debezium) |
| Saga (choreography) | Loose coupling wanted | Harder to trace (use correlation IDs) |
| Saga (orchestration) | Complex, must be deterministic | Coordinator = bottleneck |

### Deep dive — Idempotency (the "duplicate event" defence)

This is the same idempotency as Q7 — the consumer side. Two layers of defence:

```text
 Duplicate arrives ──> 1. Check processed_events table  ──> already seen? ──YES──> SKIP
                           (unique event_id)                        │
                                                                    NO
                                                                    ▼
                                                      2. Process (in same tx,
                                                         mark event_id)
                                                                    │
                                                                    ▼
                                                       Crash before commit?
                                                       → event redelivered
                                                       → caught again by check 1
```

---

## Q6. What tools do you use for communication between microservices?

**TL;DR:** Two patterns — **synchronous**: REST with Feign/WebClient; **asynchronous**: **Apache Kafka** for events; Redis for caching/rate limiting; gRPC where low-latency point-to-point calls are needed.

**Details:**
- **REST (API gateway + Feign/WebClient)** — for request/reply, CRUD, and gateway orchestration. Feign for declarative clients, WebClient (reactive) for non-blocking calls.
- **Apache Kafka** — for event-driven, decoupled communication, enabling real-time streaming, replay, and resilience.
- **Redis** — cache + distributed rate limiting.
- **Service discovery / config** — Eureka/Consul or K8s Service DNS, externalized config via Config Server.
- **API Gateway** — single entry point: routing, auth, rate limiting, correlation IDs, CORS.

**Mention why:** sync = simple + request/reply; async = decoupling, resilience, replayable events. Rule of thumb: use events for *notifications/intent*, REST for *queries/commands needing an immediate response*.

---

## Q7. How do you handle failures in asynchronous communication?

**TL;DR:** Retries with backoff, dead-letter queues (DLQs), idempotent consumers, circuit breakers, and monitoring/alerting — so a failed event never silently disappears.

**Details:**
1. **Retry with exponential backoff** — retry topics with increasing delays.
2. **Dead Letter Queue (DLQ)** — after N retries, poison messages go to a DLQ topic so they don't block the main pipeline; alert + manual/automated reprocessing.
3. **Idempotency** — consumers dedupe by event ID so retries are safe.

   > **Why?** Kafka remembers progress by *committing an offset*. Sequence: consumer pulls message M ("debit $100") → processes it (debits $100) → **crashes before committing the offset**. Kafka doesn't know M finished, so it **redelivers M** → you debit $100 again → user charged twice. **Idempotent** = running the operation 1 time or 10 times gives the same result.
   >
   > **Fix — dedupe by event ID:**
   > ```sql
   > INSERT INTO processed_events (event_id, processed_at)
   > VALUES ('evt_42', now())
   > ON CONFLICT (event_id) DO NOTHING;
   > ```
   > - Insert affected **1 row** → first time → process normally.
   > - Insert affected **0 rows** → already processed → skip.
   > The claim + processing happen in one DB transaction, so a crash either leaves the claim uncommitted (safe to retry) or fully committed (skipped on retry).
   >
   > **Alternative:** use a natural unique key — `UNIQUE(payment_id)` on the table; the second insert fails and you catch it.
   >
   > *Analogy: waiter resubmits your order because the first "timed out"; the kitchen checks "order #42 already exists" and cooks it once.*

5. **At-least-once + ordering** — brokers like Kafka offer at-least-once by default; I design consumers to handle duplicates; partition keys preserve per-entity ordering.

   > **At-least-once** = a message is **never lost, but may be delivered more than once** (the crash-before-commit scenario above causes redelivery).
   >
   > **Ordering** = Kafka guarantees order **only within one partition** — no global order. To preserve order *per entity*, choose the **partition key**:
   > ```java
   > // key = accountId → all ACC-77 events hash to the SAME partition → read in order
   > producer.send(new ProducerRecord<>("account-events", accountId, event));
   > ```
   > Key `null` → round-robin across partitions → order lost.
   >
   > **Why it matters (bank account):** events `DEPOSIT 100`, `WITHDRAW 50` for ACC-77. Correct order gives +50; reversed gives -50. With `key = accountId`, both land in one partition → processed in the right order.
   >
   > **How the two combine:**
   > ```text
   > At-least-once  →  [DEPOSIT, DEPOSIT, WITHDRAW]   (dup, but in order)
   > Dedupe by ID   →  removes the extra DEPOSIT
   > Net effect:       [DEPOSIT, WITHDRAW] applied once, in order ✓
   > ```
   > *Memory hooks: At-least-once → "no loss, possible duplicates" → handle with idempotency. Ordering → "per partition only" → handle with a partition key per entity.*

4. **Circuit breaker** — with **Resilience4j** so a failing downstream service doesn't cascade; fallback logic kicks in.

6. **Observability** — metrics on consumer lag, error rates, and DLQ depth, with alerts.

### Deep dive — the full "duplicate event" lifecycle in Kafka

Where do duplicates actually come from? Follow the timeline — the culprit is **when you commit the offset**:

```text
TIMELINE 1 — GOOD (commit AFTER processing)
┌────────────┐        ┌──────────────────────────────┐
│  KAFKA     │        │         Consumer             │
│ partition 0│        │                              │
│  msg: 5    │        │  poll() → get msg 5          │
│  msg: 6    │        │  process msg 5 (debit $100)  │
│            │        │  commit offset = 5  ✓       │
└────────────┘        └──────────────────────────────┘
   → msg 5 counted as done, never redelivered (unless a real broker fault)

TIMELINE 2 — DUPLICATE (crash BETWEEN process and commit)
┌────────────┐        ┌──────────────────────────────┐
│  KAFKA     │        │         Consumer             │
│ partition 0│        │                              │
│  msg: 5    │        │  poll() → get msg 5          │
│  msg: 6    │        │  process msg 5 (debit $100) !!│
│            │        │  !! CRASH before commit      │
└────────────┘        └──────────────────────────────┘
   consumer restarts → Kafka says "last committed = 4"
   → REDELIVERS msg 5 → debit $100 AGAIN  X  (user charged twice)
```

**Why Kafka allows this:** Kafka's guarantee is **at-least-once** by default — a message is *never lost*, but *can be delivered more than once*. That's a deliberate trade-off: committing before processing (at-most-once) would lose messages on crash; committing after (at-least-once) can duplicate. There is **no middle ground in the default config** — which is exactly why consumers MUST be idempotent.

**What fixes it (idempotency + dedupe):**

```text
Consumer receives DUPLICATE msg 5
        │
        ▼
┌─ DB TRANSACTION (same tx as the debit) ─┐
│ INSERT INTO processed_events (event_id) │
│ VALUES ('evt_42')                       │
│ ON CONFLICT (event_id) DO NOTHING;      │
│                                        │
│ 1 row → FIRST time → do the debit       │
│ 0 rows → ALREADY done → skip            │
└─────────────────────────────────────────┘
        │
        ▼
 commit offset → msg 5 done
```

**A crash now can only mean one of two things:**
- The **transaction was committed** → dedupe row exists → redelivered msg is skipped ✓
- The **transaction was rolled back** → debit never happened AND no dedupe row → safe to process ✓

That's the elegance: **idempotency turns "at-least-once" into "effectively once".**

### Deep dive — Kafka vs SQS: what's actually different?

The #1 interview trap is treating SQS and Kafka as interchangeable. They are not.

| | Apache Kafka | AWS SQS |
|---|---|---|
| **Model** | Publish–**subscribe** (topic, many consumers, each consumer group gets every message) | **Queue** (one message, one consumer; others don't see it) |
| **Replay** | ✓ Yes — keep messages for days (retention), consumer re-reads by resetting offset | X No — message is deleted after processing |
| **Ordering** | ✓ Per-partition, forever | ✓ FIFO queues, but **1,200 msg/s** hard limit |
| **Throughput** | Extremely high (partition = parallelism) | Standard queues: high; FIFO: throttled |
| **Retention** | Days–months (disk-based) | Max 14 days |
| **Consumer model** | Pull-based + offset tracking; **consumer groups** | Pull-based, auto-delete semantics |
| **Lose messages?** | No (replication + retention) | Visibility-timeout re-delivery |

**Concrete example — an order pipeline that needs BOTH:**

```text
                     ┌──────────────┐
                     │ Order placed │
                     └──────┬───────┘
                            │
         ┌──────────────────┼──────────────────┐
         ▼                                    ▼
┌──────────────────┐              ┌──────────────────────┐
│     KAFKA        │              │        SQS           │
│  order-events    │              │   email-notify       │
│                  │              │                      │
│ > Audit Svc      │  (each       │ > Email Svc consumes │
│   (group A) gets │   group      │   the message ONCE,  │
│   every order)   │   gets it)   │   deletes it         │
│ > Notification   │              │   (one-shot)         │
│   (group B)      │              │                      │
│ > Analytics      │              │  t max 14 days      │
└──────────────────┘              └──────────────────────┘
   replay? reset offset → yes        replay? no
```

- **Audit + Analytics** must get **every** event and be able to **re-process history** → Kafka (publish-subscribe + replay).
- **Email sending** must be delivered to **exactly one worker, once** → SQS (queue semantics, no replay needed).

**How to explain the difference in one line:** *"Kafka is a log that many consumers can replay; SQS is a queue that hands each message to one consumer and forgets it."*

**Failure-handling difference:**
- **Kafka failure:** consumer crashes → offset not committed → **redelivery to the same group** → idempotency saves you. Consumer falls behind → lag metrics + alert.
- **SQS failure:** consumer crashes mid-processing → message stays *invisible* until the **visibility timeout** expires → redelivered to any worker → must also be idempotent. Message fails repeatedly → after `maxReceiveCount` → sent to the **SQS DLQ**.

**Both** still end at "make consumers idempotent" — but the ordering, replay, and fan-out capabilities are completely different.

---

## Q8. What security measures do you implement for your microservices and REST APIs?

**TL;DR:** JWT + OAuth2 at the gateway, TLS in transit, secrets in a vault/secrets manager, input validation, rate limiting, and least-privilege access.

**Details:**
- **Authentication/Authorization** — **OAuth2 + JWT** validated at the **API gateway** (single entry point); scopes/roles checked per route. Internal services trust the gateway or use mTLS for service-to-service auth.
- **Transport security** — all traffic HTTPS/TLS; load balancer handles **SSL termination**.
- **Rate limiting** — Redis-based rate limiting at the gateway to prevent abuse/DoS.
- **Secrets management** — no secrets in code; externalized via environment variables / secrets manager / K8s secrets.
- **Input validation & OWASP** — validate/sanitize all inputs, parameterized SQL (no injection), escape output (XSS), CSRF protection for web flows, locked-down CORS.
- **Audit** — log all sensitive access for compliance; apply least-privilege IAM/bucket policies; encrypt data at rest.
- **CI security** — static/SAST scans (e.g., SonarQube) as quality gates.

---

## Q9. How do you ensure application performance is not compromised?

**TL;DR:** Measure first, then optimize — observability, load testing, caching, async processing, DB query optimization, and profiling.

**Details:**
1. **Observability first** — dashboards for latency, throughput, error rates, resource usage; identify the real bottleneck before optimizing.
2. **Caching** — **Redis** for hot data to cut DB load.
3. **Asynchronous processing** — heavy work goes through a message broker so the API stays fast.
4. **DB optimization** — proper indexing, avoiding N+1 queries, query tuning, connection pooling.
5. **Efficient data transfer** — DTOs instead of entities, pagination, compression.
6. **Load testing** — JMeter/k6 to find breaking points and validate SLAs.
7. **Auto-scaling** — Kubernetes HPA scales pods on CPU/memory/latency; health checks remove unhealthy instances.
8. **Code-level** — use Java profilers (JFR/async-profiler) for hotspots, tune JVM heap/GC as needed.

**Mindset:** performance is a feature — define SLOs, monitor them, and optimize the bottleneck with evidence.

### Deep dive — "DTOs instead of entities": how and why

Returning JPA **entities** directly in REST responses leaks your DB schema and wastes bandwidth:

```text
X WRONG — return the entity
┌──────────────┐   GET /user/1   ┌──────────────┐
│   Database    │ ──────────────>│   Response   │  sends EVERY column, incl.
│  user table   │  select *      │   Entity     │  passwordHash, createdAt,
└──────────────┘                └──────────────┘  lazy relations → N+1
```

**Problems:** exposes `passwordHash`/internal fields X, sends columns the client never uses X, forces a full query (no projection) X, lazy `@OneToMany` collections throw `LazyInitializationException` outside the transaction X.

```text
✓ CORRECT — DTO as the API contract
┌──────────────┐   projection/query   ┌──────────────┐   filtered  ┌──────────────┐
│   Database    │ ──────────────────> │   Service     │ ──────────>│   Response   │
│  user table   │  only needed cols   │   maps        │            │    DTO       │
└──────────────┘                      └──────────────┘            └──────────────┘
```

```java
// Entity (internal — never leaves the service)
@Entity
public class User {
    private Long id;
    private String name;
    private String email;
    private String passwordHash;   // internal!
    @OneToMany private List<Order> orders; // lazy — heavy!
}

// DTO (the public contract — only what the client needs)
public record UserDto(Long id, String name, String email) {}

// Service maps entity → DTO, or queries directly into the DTO
@Service
public class UserService {
    public UserDto getUser(Long id) {
        User user = repo.findById(id).orElseThrow();   // fetch
        return new UserDto(user.getId(), user.getName(), user.getEmail());
        // better for big tables: a JPQL constructor/projection query
        // SELECT new UserDto(u.id, u.name, u.email) FROM User u WHERE u.id = ?1
    }
}
```

**Why it helps performance:** smaller payloads, no accidental lazy-loading (no N+1), and with projections the DB only reads the columns you need.

### Deep dive — load testing with JMeter / k6

Goal: find the **breaking point** and prove you meet **SLAs (p99 < X ms, throughput > Y rps, error < 1%)**.

```text
                     ┌──────────────┐
                     │   Load Test   │  k6 / JMeter
                     └──────┬───────┘
                            │ simulate real users
                            ▼
                 ┌──────────────────────┐
                 │   App under test     │   e.g. GET /orders
                 └──────────┬───────────┘
                            │  collect metrics
                            ▼
┌──────────────┐   ┌──────────────┐   ┌──────────────────┐
│ Throughput   │   │   Latency    │   │   Error rate     │
│ (req/sec)    │   │ (p50/p95/p99)│   │  (5xx, timeouts) │
└──────────────┘   └──────────────┘   └──────────────────┘
```

**The classic ramp-up finds the knee (breaking point):**

```text
req/s
  ▲
  │            X breaking point — latency explodes, errors spike
  │           /
  │     ____/
  │    /      ← sustained plateau = your real capacity
  │   /
  │  /
  │ /
  └──────────────────────────→ concurrent users / time
```

```javascript
// k6 — tiny, scriptable, runs in CI
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  stages: [ { duration: '1m', target: 100 }, // ramp up to 100 VUs
            { duration: '3m', target: 100 }, // hold
            { duration: '1m', target: 0  } ], // ramp down
  thresholds: { 'http_req_duration{type:slow}': ['p(99)<500'], http_req_failed: ['rate<0.01'] },
};

export default function () {
  check(http.get('https://api.example.com/orders'), { 'status 200': r => r.status === 200 });
}
```

**How I use the results:** if p99 explodes at 200 rps but the SLA is 500 rps → I profile (below) to find *where* the time goes, fix it, and re-run. Load testing is a *measurement loop*, not a one-off.

### Deep dive — auto-scaling: how Kubernetes HPA actually works

```text
                    ┌──────────────────────────────────────────┐
                    │         Kubernetes Control Plane        │
                    │                                          │
                    │  ┌──────────────────────────────────┐   │
                    │  │  HorizontalPodAutoscaler (HPA)   │   │
                    │  │  desiredPods = ceil(currentMetric│   │
                    │  │    / targetMetric x currentPods) │   │
                    │  └──────────────┬───────────────────┘   │
                    │                 │  "scale to 8"          │
                    └─────────────────┼───────────────────────┘
                                      │
     ┌───────────┐  metrics-server    ▼
     │  Pod CPU   │ ──> 8/10 pods running <── ReplicaSet updates
     └───────────┘        │
                          ▼
              ┌───────────────────────┐
              │   ALB / Service       │   routes traffic to healthy pods only
              └───────────────────────┘
                          │
               ┌──────────┴──────────┐
               ▼                     ▼
        ┌─────────────┐        ┌─────────────┐
        │ Pod (ready) │        │ Pod (ready) │   ... +6 more
        └─────────────┘        └─────────────┘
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
    - type: Resource
      resource: { name: memory, target: { type: Utilization, averageUtilization: 70 } }
    - type: Pods
      pods: { metric: { name: request_latency_p99 }, target: { type: AverageValue, averageValue: 200m } }
  behavior:
    scaleDown: { stabilizationWindowSeconds: 300 }   # don't thrash
```

**Key points to say:**
- HPA reads metrics (CPU/memory via metrics-server, custom metrics like **p99 latency** via Prometheus adapter) and computes `desiredReplicas = ceil(current / target x currentReplicas)`.
- **Readiness probes** decide if a pod receives traffic — a pod that's alive but failing health checks is *removed from the load balancer* (not killed), so users never hit broken instances.
- **Liveness probes** restart a pod stuck in a bad state (self-healing).
- Add a **stabilization window** on scale-down so a 1-second CPU spike doesn't collapse your fleet (thrashing).

### Deep dive — Java profiling: JFR + async-profiler, and JVM tuning

Symptoms vs tools — profiling tells you **WHERE** the CPU/heap time goes, not a guess:

```text
"API is slow"
     │
     ├─> CPU-bound?  ──> async-profiler / JFR CPU profile
     │                    flame graph → "40% time in toString() of AuditLog"
     │
     ├─> Memory/GC?  ──> JFR GC events + heap dump (jmap) → find
     │                    the class eating 2GB (leak / too-large cache)
     │
     ├─> Blocked on DB?─> slow-query log + EXPLAIN → missing index
     │
     └─> Lock contention?─> JFR "Thread Blocked" → synchronized hot path
```

**async-profiler — CPU flame graph (the classic "where is the time?")**

```text
                          __flat
        _HttpService.run__|__parsePayload__|__AuditLogger.write
        |                 |                |__JsonMapper.toString   ← 40%!
        |                 |__DBRepository.find  ← 25%
        └__SecurityFilter.authenticate  ← 15%
```

```bash
# capture 60s of CPU profile and open the flame graph in a browser
./async-profiler -d 60 -f /tmp/profile.html $(pgrep -f orders-api)
# then: "Click JsonMapper.toString — why is it hot? We don't need to log the whole body"
# fix → smaller logs / skip body logging → re-profile → confirm p99 dropped
```

**JFR (Java Flight Recorder) — zero-overhead, built into the JVM:**

```bash
jcmd <pid> JFR.start duration=60s filename=flight.jfr
# open flight.jfr in JDK Mission Control:
#   - CPU Load (per thread/GC)
#   - GC pauses: "too many Full GC" → heap too small OR leak
#   - Allocation profile: which code path allocates the most
```

**JVM tuning — only AFTER profiling tells you why:**

| Symptom (from JFR) | Tuning | Example flag |
|---|---|---|
| Too many Full GCs, old-gen fills up | Raise/equalize heap | `-Xmx4g` |
| Long pauses, heap is fine | Switch/configure GC | `-XX:+UseG1GC` (default) → tune `-XX:MaxGCPauseMillis=200`, or ZGC `-XX:+UseZGC` for very large heaps |
| Threads starving, CPU idle | Tune thread pools / I/O | `-Dreactor.netty.ioWorkerCount=...` |
| Metaspace errors | Raise metaspace | `-XX:MaxMetaspaceSize=512m` |

**The one sentence to say in an interview:** *"I never tune the JVM blindly — I profile first with async-profiler/JFR, find the hotspot with evidence, fix the code or DB, and only then adjust GC/heap flags if the profile says memory management is the bottleneck."*

---

## Q10. How do you maintain data consistency between Redis cache and the database?

**TL;DR:** **Cache-aside (lazy loading)** with TTL + **cache invalidation on write**; for critical flows, write-through or message-driven invalidation.

**Details:**
- **Cache-aside (read path):** read cache → on miss, read DB → write back to cache with TTL.
- **Write path:** update DB first, then **invalidate/delete** the cache key. Deleting is safer than updating (avoids a race with a concurrent read).
- **Handle the race:** if a stale read fills the cache between DB update and invalidation, the TTL bounds the staleness; use a short TTL for hot data.
- **Event-driven invalidation:** when the DB changes, publish an event; other services invalidate their cache on receiving it — keeps caches consistent without coupling.
- **When strong consistency is required**, skip cache for that path or use write-through + versioning.

**Golden rule:** *Cache is for reads, not the source of truth. Design for tolerance to short staleness and bound it with TTL.*

### Deep dive — how Redis powers rate limiting (the "why Redis" question)

Rate limiting needs two things that a plain DB cannot give: **atomic counters** and **in-memory speed**. Redis does both with a single command.

**Option 1 — Fixed window (simple, the INCR trick):**

```text
Client request ──> Gateway ──> Redis: INCR "rl:user:42:minute:16:35"
                                   │
                                   ▼
                     INCR returns the new count
                     count == 1 → also EXPIRE key in 60s
                     │
          count > limit (e.g. 10) ──> 429 Too Many Requests !!
          count <= limit        ──>  forward to backend ✓
```

```java
// RedisTemplate — one round trip, fully atomic
Long count = redisTemplate.opsForValue()
        .increment("rl:" + userId + ":" + minuteOfDay());
if (count != null && count == 1L) {
    redisTemplate.expire("rl:" + userId + ":" + minuteOfDay(), 60, TimeUnit.SECONDS);
}
if (count > 10) { throw new RateLimitExceededException(); }
```

**Why a single `INCR` matters:** if two requests arrived at the same instant and we did *read-then-write* (GET → check → SET), two threads could both read `9`, both pass, and you'd allow 11 requests. `INCR` is **atomic** — Redis executes it as one operation, so it's race-free without locks.

**Option 2 — Token bucket (burst control, the interview-favourite):**

Allows smooth bursts — tokens refill at a fixed rate (like a bucket filling with water). Classic use: allow a burst of 5, then 1/sec.

```lua
-- Lua runs INSIDE Redis → atomic, no network round-trips between check + update
local key      = KEYS[1]              -- "rl:user:42"
local capacity = tonumber(ARGV[1])    -- max tokens = 5
local refill   = tonumber(ARGV[2])    -- refill rate per second = 1

local bucket = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(bucket[1] or capacity)
local ts     = tonumber(bucket[2] or 0)
local now    = redis.call("TIME")[1]

local elapsed = now - ts
tokens = math.min(capacity, tokens + elapsed * refill)   -- refill, capped

local allowed = 0
if tokens >= 1 then
    tokens = tokens - 1
    allowed = 1
end
redis.call("HMSET", key, "tokens", tokens, "ts", now)
redis.call("EXPIRE", key, 60)
return allowed
```

```text
tokens
  ▲   bucket capacity = 5
 5│  ────■
 4│      │ ■
 3│      │ │ ■         ──> request consumes 1 token
 2│      │ │ │ ■           refill adds rate x seconds
 1│      │ │ │ │ ■
  └──────────────────────────> time
```

**Why Redis over a DB for this:**
| Need | Redis | Relational DB |
|---|---|---|
| Sub-millisecond read+write per request | ✓ ~0.1ms in-memory | X ~1–10ms + connection |
| Atomic increment without locks | ✓ single `INCR` / Lua | ! `SELECT ... FOR UPDATE` locks rows |
| Distributed (multiple app pods share one counter) | ✓ shared key | ✓ but slower |
| Auto-expiring windows | ✓ `EXPIRE`/TTL | ! needs a cleanup job |

**Distributed correctness point to make:** because all pods hit the *same* Redis key, the limit is enforced **across the fleet**, not per-instance (a per-JVM counter would let 10 pods x 10 = 100 requests through).

---

## Q11. Which databases have you worked with, and how confident are you with your database skills?

**TL;DR:** Relational: **MySQL, PostgreSQL**; warehouse: **Snowflake**; NoSQL: **MongoDB** (actively exploring); plus **Redis** (cache) and object storage (S3). Confident in relational modeling, SQL tuning, and data migrations.

**Details:**
- **MySQL / PostgreSQL** — schema design, normalization, joins, indexes, transactions (ACID), and **migrations** (Flyway/Liquibase).
- **Snowflake** — data warehousing: ELT pipelines, profiling and optimizing large analytical queries on very large (billion+ row) datasets.
- **Redis** — caching and rate limiting.
- **MongoDB** — document modeling (exploring for RAG/vector use cases with GenAI).
- **Example to quote:** profiled and queried tables with **1B+ records** in seconds, and migrated critical data pipelines to a modern warehouse.

**Confidence framing:** "Very comfortable with relational databases and SQL — I design schemas and tune queries daily. Confident at warehouse scale with Snowflake. MongoDB I'm hands-on and growing."

---

## Q12. Can you discuss your experience with Agile processes?

**TL;DR:** 3+ years working in **Scrum** (2-week sprints) — daily standups, sprint planning, refinement, reviews, retrospectives, and owning stories end-to-end.

**Details:**
- **Roles & ceremonies** — participate in sprint planning, backlog refinement, daily standups, sprint review/demo, and retrospectives.
- **Ownership** — take stories from refinement through design, implementation, testing, and deployment; give estimates and raise blockers early.
- **Cross-functional** — collaborate with product owners, QA, and other teams; handle dependencies.
- **Continuous improvement** — act on retrospective action items; improve test coverage and CI.
- **Also used** kanban-style flow for ops/migration tasks with support rotation.

**Framing:** "Agile isn't just ceremonies for me — it's fast feedback, small batches, and owning delivery."

---

## Q13. How do you perform estimation for new features?

**TL;DR:** Break the feature into tasks → size with **story points (Planning Poker / Fibonacci or T-shirt)** → use **velocity** for calendar time → add buffer for unknowns and testing.

**Details:**
1. **Understand the requirement first** — clarify acceptance criteria and edge cases in refinement.
2. **Break it down** — decompose into small tasks (UI, service, DB, tests, deployment, docs).
3. **Size with the team** — **Planning Poker** (Fibonacci) so the team shares context; or T-shirt sizes (S/M/L/XL).
4. **Use velocity** — map points to time from past sprint velocity, not gut feeling.
5. **Account for risk** — add buffer for unknowns, integration, testing, and review.
6. **Track and learn** — compare estimates to actuals in retrospectives.

**Example:** for migration work, I estimated per-item (data copy + validation + cutover), which was far more accurate than sizing the whole project.

---

## Q14. How do you ensure code quality in your project?

**TL;DR:** Code reviews, unit/integration tests, static analysis (SonarQube) as CI quality gates, and clean-code practices.

**Details:**
- **Unit tests** — JUnit + Mockito (Java), Jest (frontend); target high coverage (e.g., 90%+) and test behavior, not implementation.
- **Integration tests** — Spring Boot Test + Testcontainers for DB/broker interactions; component tests at service boundaries.
- **Code reviews** — mandatory PR reviews with checklists (correctness, edge cases, performance, security).
- **Static analysis** — SonarQube quality gates in CI: coverage %, code smells, security hotspots — block merge if failing.
- **CI/CD** — build → test → static scan → containerize → deploy; fast feedback.
- **Clean code** — SOLID, meaningful names, small methods, avoid over-engineering; refactoring is continuous.
- **Mentoring** — helped junior engineers adopt these standards.

**Result to quote:** *"Consistently shipped with high test coverage and enforced quality gates, reducing regression incidents."*

---

## Q15. What is your preferred work arrangement, and how do you manage project demands, overtime, rotational shifts, or weekend support?

**TL;DR:** Flexible and dependable — open to hybrid/onsite, comfortable with rotational shifts and occasional weekend support.

**Details:**
- **Work arrangement:** comfortable with hybrid or onsite; adapted to cross-timezone collaboration and overlapping with US hours in past roles.
- **Ownership mindset:** when a release or incident needs it, I stay back or jump in — it comes with owning production systems.
- **Balance:** disciplined about automation and testing, which reduces firefighting and keeps load sustainable.
- **On-call:** participated in support rotations, triaging and fixing issues quickly using dashboards and alerts.

**Frame it as a strength:** "I prioritize reliability — because I build observability and tests, weekend incidents are rare; but when they happen, I own them."

---

## Q16. What are your thoughts on AI tools like GitHub Copilot?

**TL;DR:** I use them as an **accelerator, not a replacement** — great for boilerplate, tests, and exploring APIs; I always review, understand, and test what they generate.

**Details:**
- **Where they shine:** generating boilerplate (DTOs, mappers, configs), writing unit tests, explaining unfamiliar code/APIs, and getting started fast.
- **Where to be careful:** security and correctness — AI can produce confident-but-wrong or insecure code. Never paste it blindly.
- **My practice:** treat it like a senior pair-programmer's suggestion — review line-by-line, run tests, and match the system's conventions.
- **Beyond Copilot:** I'm actively exploring **LLMs, RAG, and Agentic AI** — building POCs with LangChain and vector databases. So I understand both how to *use* AI tools and how to *build* with them.

**Closing line:** "AI amplifies a strong engineer; it doesn't replace the judgment, design thinking, and ownership that matter most."

---

## Bonus — Quick-reference patterns (memorize these one-liners)

| Concept | One-liner |
|---|---|
| Database-per-service | Each service owns its schema; no direct cross-service DB access. |
| Eventual consistency | Design for short-term inconsistency; converge via events. |
| Outbox pattern | DB write + event write in same local transaction → atomic, no lost events. |
| Idempotency | Dedupe events by ID so broker redelivery is safe. |
| Saga | Multi-step workflow with compensating actions on failure. |
| Cache-aside | Read cache → miss → DB → write back; invalidate on write. |
| Circuit breaker | Fail fast + fallback so downstream failures don't cascade. |
| DLQ | After retries, poison messages parked for inspection/replay. |
| API Gateway | Single entry point: routing, auth, rate limiting, correlation IDs. |
| Autoscaling | Kubernetes HPA + health checks for resilience. |
