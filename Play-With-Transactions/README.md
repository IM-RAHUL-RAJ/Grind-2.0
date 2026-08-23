# 🏦 Play With Transactions

> **From `@Transactional` internals to distributed Sagas — told through one bank transfer that keeps going wrong.**
>
> 6 scenarios · 1 transfer · every edge case interviews love.

📄 **[Read the full PDF →](./Play-With-Transactions.pdf)** (24 pages, designed for deep reading)

---

## Why this exists

Most tutorials teach `@Transactional` as a magic annotation. Then production breaks:

> *"I added @Transactional but my data was partially saved."*

This is a **story-driven deep dive** where a single money transfer — *Rahul sends ₹10,000 to John* — fails in every interesting way possible. Each failure drags you one layer deeper: from COMMIT/ROLLBACK semantics all the way down to distributed Sagas and the Transactional Outbox. Concepts aren't listed as trivia; they're **forced into existence by real bugs**.

---

## The Story Arc 🧵

| # | Scenario | The trap | The lesson |
|---|----------|----------|------------|
| **1A** | [Inside a Database Transaction](#-scenario-1a--inside-a-database-transaction) | First UPDATE succeeds, second fails | Transactions, COMMIT/ROLLBACK, connections & auto-commit |
| **1B** | [Beans, Proxies & AOP](#-scenario-1b--how-transactional-actually-works) | "How does Spring run code around my method?" | Beans, ApplicationContext, Proxy pattern, self-invocation |
| **1C** | [An Exception Happened… but Spring Still Committed 😱](#-scenario-1c--exceptions-that-refuse-to-roll-back) | `throw new Exception()` → data saved anyway | Checked vs unchecked rollback rules, swallowed exceptions |
| **1D** | [Transaction Propagation](#-scenario-1d--propagation-required-vs-requires_new) | Outer rolled back, audit log still committed! | REQUIRED vs REQUIRES_NEW vs NESTED, connection-pool cost |
| **2** | ["Did John Receive the Money?"](https://github.com/) 🏦 | Bank B commits, response lost over network | Unknown outcomes, idempotency, Saga compensation |
| **2A** | [Dual Write Problem & Outbox](https://github.com/) 📦 | DB commit + Kafka publish = two fates | Transactional Outbox, CDC, at-least-once + idempotent consumers |

---

## 🔍 Scenario 1A — Inside a Database Transaction

```
Rahul ₹50,000  ──transfer──►  John ₹20,000        (₹10,000)

BEGIN TRANSACTION
   UPDATE Rahul  -₹10,000   ✅
   UPDATE John   +₹10,000   ❌ database error
ROLLBACK          → world restored ✅
```

**Key ideas:** a transaction groups operations until *you* say they're all good · COMMIT = make permanent · ROLLBACK = forget this transaction · **all atomic operations must ride the same connection** · auto-commit silently destroys atomicity by committing every statement instantly.

Plain JDBC shows what Spring hides:

```java
connection.setAutoCommit(false);  // stop committing per-statement
updateRahul(connection);          // same connection
updateJohn(connection);           // same connection
connection.commit();              // or rollback() on failure
```

## 🎭 Scenario 1B — How @Transactional Actually Works

Your method contains no `begin()` / `commit()`. So who runs them?

```
Controller → TransferService PROXY → Actual TransferService
                  │                        │
            BEGIN TX                 deductMoney()
            try { … }                creditMoney()
            commit / rollback
```

- **Bean** — an object Spring creates & manages inside the **ApplicationContext**
- **Proxy** — a wrapper Spring inserts so it can run behavior *around* your method
- **AOP** — cross-cutting concerns (transactions, caching, security) applied via proxies — `@Transactional`, `@Cacheable`, `@Async`, `@PreAuthorize` are all the same trick
- 🚨 **Self-invocation**: `this.transfer()` never crosses the proxy → annotation silently ignored. Fix: call across a bean boundary.

> ⚡ **@Transactional exists ≠ transaction started**

## 💥 Scenario 1C — Exceptions That Refuse to Roll Back

Spring's default rules — memorize them:

| Outcome | Default |
|---|---|
| Normal return | ✅ COMMIT |
| `RuntimeException` / `Error` | ✅ ROLLBACK |
| **Checked exception** | ⚠️ **COMMIT** (!) |

And the second killer: **swallowing exceptions**.

```java
try { deductRahul(); creditJohn(); }
catch (Exception e) { log.error("failed"); }   // method returns normally
                                                // proxy sees SUCCESS → COMMIT 😱
```

Fixes: let it escape · catch-log-**rethrow** · or force it with `setRollbackOnly()`. Prefer business exceptions extending `RuntimeException`, or declare `rollbackFor = Exception.class`.

## 🔀 Scenario 1D — Propagation: REQUIRED vs REQUIRES_NEW

Inner `saveAuditLog()` also has `@Transactional` — join T1 or start your own?

| | REQUIRED (default) | REQUIRES_NEW |
|---|---|---|
| Existing TX? | Join it | Suspend it ⏸️ |
| Own transaction? | Only if none exists | Always |
| Survives outer rollback? | ❌ | ✅ if already committed |

REQUIRES_NEW is why *"transfer failed but audit trail survived"* — and why your connection pool drains 2× under load. Don't confuse **NESTED** (savepoint inside T1) with REQUIRES_NEW (independent T2).

## 🌍 Scenario 2 — The Distributed Problem

Two banks, two databases, one HTTP call between them. Bank B credits John, commits… and the response dies in the network.

```
Bank A: debit Rahul → HTTP → ??? → TimeoutException → ROLLBACK
Bank B:                    credit John → COMMIT ✅
Result: ₹70,000 became ₹80,000 ❌  — money created from nothing
```

Local rollback cannot undo remote commits — there's no time machine. Retrying creates duplicates. The way out:

1. **Idempotency keys** — `transferId UNIQUE` at Bank B; same request twice = credited once
2. **Status queries** — `GET /transfers/TXN-12345`
3. **Saga** — each step commits locally; failures trigger explicit **compensations** (refund ≠ rollback!)

> 🔥 *Can `@Transactional` span microservices?* No — each service owns its local transaction; we coordinate via Saga + idempotency + retries for eventual consistency.

## 📦 Scenario 2A — Dual Write & Transactional Outbox

```java
@Transactional
public void transfer() {
    debitRahul();
    kafkaTemplate.send(...);   // ← dual write: DB ✅ Kafka ❌ (or vice versa)
}
```

Both orders of failure lose or invent money. The fix — make the event a **database row in the same transaction**:

```
BEGIN T1
  ├─ debit Rahul
  └─ INSERT outbox_events (status=PENDING)     ← same DB, same TX!
COMMIT ──► Publisher (polling @Scheduled or CDC/Debezium) ──► Kafka ──► Bank B
```

Publisher may crash after send but before marking PUBLISHED → duplicates happen → so we accept **at-least-once delivery** and make consumers idempotent:

> ✅ **At-Least-Once Delivery + Idempotent Consumer = Effectively-Once Business Processing**

---

## 🧠 The Complete Map

```
@Transactional
   └─► Spring Proxy / AOP
         └─► Local DB Transaction (one connection, auto-commit off)
               ├─► Rollback rules      (checked ≠ rollback!)
               ├─► Swallowed exceptions (never escaped → COMMIT)
               ├─► Self-invocation      (proxy bypassed)
               └─► Propagation          (REQUIRED / REQUIRES_NEW / NESTED)
                     └─► Distributed: T1 ≠ T2 → unknown outcomes
                           ├─► Idempotency keys
                           ├─► Saga + Compensation
                           └─► Dual Write → Transactional Outbox
                                 └─► At-Least-Once + Idempotent Consumers
                                       └─► Eventual Consistency 🎯
```

## 🚨 Debug Checklist — "@Transactional misbehaved!"

1. ☐ Did the call go through the Spring proxy? *(self-invocation)*
2. ☐ What exception type escaped? *(checked → commits!)*
3. ☐ Is `rollbackFor` configured?
4. ☐ Was the exception caught and swallowed?
5. ☐ Inner method using `REQUIRES_NEW`?
6. ☐ Writing to two systems? *(dual write → outbox)*

---

## How to read this

Read top-to-bottom like a story — each scenario ends by creating the problem the next scenario solves. The [PDF](./Play-With-Transactions.pdf) has visual traces, timelines, comparison tables and ready-made interview answers.

## Repository Structure

```
Play-With-Transactions/
├── README.md                      ← you are here
└── Play-With-Transactions.pdf    ← the full 24-page illustrated deep dive
```

---

*Part of an interview-prep series covering Core Java, Design Patterns, Maven/Gradle, Microservices patterns, Kafka, Concurrency — and now Transactions.*
