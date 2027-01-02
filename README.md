# Durable Job Scheduler

A background job system built on PostgreSQL: **`SELECT … FOR UPDATE SKIP LOCKED`** for exactly-once
claiming that scales horizontally, **leases** for crash recovery, **exponential backoff with full
jitter**, **poison-pill isolation** with an inspectable and replayable dead letter queue, and
**cron scheduling** with lease-based leader election.

Spring Boot 3.5, Java 21, PostgreSQL, Flyway.
**65 tests, all passing** — including concurrency proofs against a real database.

---

## What it is

A mini Temporal. Enqueue work; it runs, retries on failure, survives worker crashes, and never
silently disappears. Recurring work is defined as cron schedules that materialise into concrete
jobs ahead of time.

## The problems it solves

### 1. Enqueueing a job and writing business data must be atomic

```java
@Transactional
public void placeOrder(Order order) {
    orderRepository.save(order);                            // business state
    jobQueue.enqueue("send-confirmation-email", payload);   // the job
}                                                           // both commit, or neither
```

With RabbitMQ or SQS these are two systems with no shared transaction. Crash in between and you get
either an order nobody was told about or an email for an order that does not exist — the dual-write
problem, which needs an outbox and a relay to solve (that is App 2 in this portfolio). **When the
queue lives in the same database, it is just a second `INSERT`.**

### 2. Two workers must never claim the same job

```sql
-- BROKEN: both workers read the row, both run the job.
SELECT * FROM job WHERE status='PENDING' LIMIT 10;
UPDATE job SET status='RUNNING' WHERE id = ?;
```

In a job queue that means the customer is charged twice or emailed twice.

`SELECT … FOR UPDATE` fixes correctness but destroys scalability: worker 2 **blocks** on worker 1's
locked rows, so adding workers adds no throughput at all. `SKIP LOCKED` makes worker 2 step over them
and claim different rows immediately.

`SkipLockedClaimTest` fires **16 workers at 200 jobs** and asserts each was claimed **exactly once**.

### 3. A worker killed mid-job must not lose the work

Execution deliberately happens *outside* the claiming transaction (otherwise a five-minute job holds
a pooled connection for five minutes and exhausts the pool). The consequence is that a `kill -9`
leaves the row `RUNNING` forever — **silently lost, with the queue still looking healthy.**

Every claim takes a **lease**. When it lapses, the reaper returns the job to the queue. And the
attempt is *not* refunded, so a job that reliably kills its worker still exhausts its budget instead
of cycling forever.

### 4. Retries must not become a thundering herd

```
no jitter:     ████        ████        ████        ← 1000 jobs retry in lockstep, forever
full jitter:   ▁▂▁▃▂▁▂▃▁▂  ▂▁▃▁▂▂▃▁▂▁  ▁▃▂▁▂▁▃▂▁  ← spread across the window
```

Jobs that fail together retry together, repeatedly re-killing the dependency the instant it recovers.
Full jitter — `random(0, backoff)` — breaks the synchronisation.

### 5. One bad job must not run forever, or vanish

Exhausted retries go to `DEAD`: **parked, never deleted**, with the payload preserved so an operator
can diagnose and replay. And a permanent failure (malformed payload, HTTP 400, unregistered type)
skips retries entirely rather than burning the whole budget on something that can never succeed.

### 6. Cron must survive restarts

An in-memory timer loses every occurrence during a deploy and makes "did the 03:00 job run?"
unanswerable. Here occurrences become **real job rows created ahead of time**, so an outage shorter
than the look-ahead window causes no missed runs at all.

---

## Architecture

```
  enqueue (same transaction as your business write)
        │
        ▼
  ┌──────────────────────────────────────────────┐
  │  job table                                    │
  │  partial index WHERE status='PENDING'         │
  └───────────────┬──────────────────────────────┘
                  │  SELECT ... FOR UPDATE SKIP LOCKED
       ┌──────────┴──────────┬──────────────┐
       ▼                     ▼              ▼
   instance 1            instance 2     instance 3     ← scale out linearly
   4 workers             4 workers      4 workers
       │                     │              │
       │  TX1 claim+lease → run (NO tx) → TX2 record
       │
       ├─ success  → SUCCEEDED
       ├─ transient→ PENDING, backoff+jitter
       ├─ permanent→ DEAD immediately
       └─ crash    → lease lapses → LeaseReaper → PENDING

  cron_schedule ──(leader only)──► materialise ahead ──► job rows with future run_at
                  leader_lease                          UNIQUE (schedule, scheduled_for)
```

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full model and decision log.

---

## Quick start

```bash
docker compose up --build      # Postgres + THREE scheduler instances

# enqueue
curl -X POST localhost:8085/api/jobs -H 'Content-Type: application/json' \
  -d '{"jobType":"send-email","payload":{"to":"user@example.com"}}'

# delayed, and idempotent
curl -X POST localhost:8085/api/jobs -H 'Content-Type: application/json' \
  -d '{"jobType":"send-email","payload":{"to":"u@x.com"},
       "delaySeconds":300,"idempotencyKey":"order-42-email"}'

# a recurring schedule (preview it first — cron expressions are easy to get wrong)
curl "localhost:8085/admin/cron/preview?cronExpression=0%200%209%20*%20*%20*&timezone=Europe/London"
curl -X POST localhost:8085/admin/cron -H 'Content-Type: application/json' \
  -d '{"name":"daily-report","jobType":"generate-report",
       "cronExpression":"0 0 9 * * *","timezone":"Europe/London"}'

# operations
curl localhost:8085/admin/queue          # oldestPendingAgeSeconds is THE metric
curl localhost:8085/admin/dead           # the dead letter queue
curl -X POST localhost:8085/admin/dead/replay
curl localhost:8085/api/jobs/{id}/attempts   # full per-attempt history
```

### Tests

```bash
mvn clean verify      # 65 tests; Testcontainers starts a real Postgres
```

> On Colima, point Testcontainers at its socket once:
> ```bash
> echo 'docker.host=unix\:///'"$HOME"'/.colima/default/docker.sock' > ~/.testcontainers.properties
> ```

---

## Java & engineering principles demonstrated

### SQL & concurrency

| Technique | Where | Why |
|---|---|---|
| **`FOR UPDATE SKIP LOCKED`** | job claiming | Exactly-once *and* linearly scalable. Plain `FOR UPDATE` silently serialises the worker pool. |
| **Partial index** | `WHERE status='PENDING'` | The claim index tracks *pending work*, not table history, so it stays cache-resident forever |
| **Partial unique index** | `(cron_schedule_id, scheduled_for)` | Structural duplicate protection under a split-brain leadership window |
| **Conditional `UPDATE`** | leader election | Postgres serialises same-row updates, so exactly one instance sees `rowcount == 1` — no read-then-write race |
| **Leases** | crash recovery | Distinguishes "still working" from "died holding the job" with no cross-process heartbeat |
| **Short transactions** | claim / record | A job never holds a pooled connection while running |
| **`@JdbcTypeCode(SqlTypes.JSON)`** | payload | Without it Hibernate binds String as `varchar` and Postgres refuses the `jsonb` cast |

### Java 21

| Feature | Where | Why |
|---|---|---|
| **Records** | `ClaimedJob`, `Outcome`, DTOs | `ClaimedJob` is an immutable snapshot, safe to carry *outside* the claiming transaction |
| **Enum with behaviour** | `JobStatus.isTerminal()` | The lifecycle lives on the type |
| **Interface + default methods** | `JobHandler.leaseDuration()` | Handlers override only what differs from the sensible default |
| **Text blocks** | native SQL | The exact SQL matters enough here to be written out and read |
| **`SecureRandom`** | jitter | Correlated pseudo-randomness across instances would partly defeat the jitter |
| **Try-with-resources on `ExecutorService`** | tests | Java 21 made it `AutoCloseable`; the block cannot exit before workers finish |

### Design

- **Interface segregation** — `JobHandler` has one required method. Adding a job type means one
  class, and the registry wires it automatically.
- **Fail fast on ambiguity** — duplicate `jobType` registrations fail the *application*, not a
  request. Discovering it at startup costs seconds; discovering it in production means half the jobs
  ran the wrong code with no error anywhere.
- **Optional dependency on a conditional bean** — `AdminController` takes an
  `ObjectProvider<CronScheduleRunner>`. A direct dependency would make `@ConditionalOnProperty`
  unusable: disabling cron would fail the whole context.
- **Timer separated from transactional worker** — `CronScheduleRunner` vs `CronMaterialiser`,
  `WorkerPool` vs `JobExecutor`. A `@Scheduled` method calling `this.transactionalMethod()` bypasses
  the Spring proxy and runs with **no transaction**, while still looking correct in the source.
- **Bounded everything** — one claimed job per worker, retry budget, backoff ceiling, catch-up window, lease
  duration, drain timeout. Every unbounded quantity is an outage waiting for the right input.

### Testing

| Suite | Count | Proves |
|---|---|---|
| `SkipLockedClaimTest` | 6 | **16 workers, 200 jobs, zero double-claims**; priority ordering; parallel progress |
| `BackoffPolicyTest` | 7 | Exponential growth, capping, **no overflow at `Integer.MAX_VALUE`**, jitter distribution |
| `RetryAndPoisonTest` | 10 | Retry to success, poison → DEAD, permanent fast-path, DLQ replay, idempotent enqueue |
| `LeaseReaperTest` | 6 | Crash recovery; live leases untouched; **attempt not refunded** |
| `LeaderElectionTest` | 8 | **20 instances → exactly 1 leader**; renewal; expiry takeover; release |
| `CronMaterialiserTest` | 12 | Ahead-of-time materialisation, no duplicates, bounded catch-up, timezone handling |
| `SchedulerEndToEndTest` | 7 | The live worker pool executing 100 jobs exactly once, over HTTP |

Techniques worth calling out:

- **A dead worker is simulated in SQL** (`UPDATE job SET leased_until = now() - interval '1 minute'`).
  That is exactly what the database sees after a `kill -9`, and it avoids the flakiness of actually
  killing a thread.
- **`CountDownLatch` start gates** so 16 workers contend *simultaneously*. Without one, threads
  trickle in as the executor schedules them and no contention is ever created — a common way for a
  concurrency test to pass while proving nothing.
- **A concurrent `Set` of claimed ids**, so a duplicate claim surfaces as a failed `add` — the exact
  failure a broken lock would produce.
- **Real Postgres, never H2.** The design rests on `SKIP LOCKED`, partial indexes, and partial unique
  indexes. H2 supports none of them faithfully; a test against it would exercise a different
  concurrency model and pass.
- **`@DirtiesContext`** on the end-to-end test, because its live worker pool would otherwise keep
  polling the shared database during *other* test classes.

---

## Project layout

```
src/main/java/com/portfolio/scheduler/
├── domain/    Job (lifecycle + lease), JobStatus, JobAttempt (history, not just last_error)
├── queue/     JobRepository (the SKIP LOCKED SQL), JobQueue (transactional enqueue), BackoffPolicy
├── worker/    JobExecutor (claim / execute / record), WorkerPool, LeaseReaper
├── leader/    LeaderElector — conditional UPDATE lease
├── cron/      CronSchedule, CronMaterialiser (ahead-of-time), CronScheduleRunner (leader-gated)
├── handler/   JobHandler, JobContext, PermanentJobException, JobHandlerRegistry
├── api/       JobController, AdminController (queue stats, DLQ, cron preview)
└── config/    SchedulerProperties, injectable Clock
docs/ARCHITECTURE.md
```

---

## Resume bullet

> Built a durable job scheduler on PostgreSQL (Spring Boot 3.5, Java 21) using
> `SELECT … FOR UPDATE SKIP LOCKED` so workers claim jobs exactly once while scaling horizontally —
> verified by a Testcontainers test asserting zero double-claims across 16 concurrent workers and 200
> jobs, where plain `FOR UPDATE` would silently serialise the pool. Implemented lease-based crash
> recovery that returns jobs abandoned by killed workers without refunding the attempt (so a
> crash-inducing payload still reaches the dead letter queue), exponential backoff with full jitter
> to prevent retry thundering herds, and cron scheduling that materialises occurrences ahead of time
> under a database-lease leader election, with a partial unique index guaranteeing no duplicate runs
> even during a split-brain window.

## Interview questions this project prepares you for

- Database queue vs message broker — when does each win?
- What exactly does `SKIP LOCKED` add over `FOR UPDATE`? What breaks without each?
- Why is the claim index partial?
- Why does execution happen outside the claiming transaction? What does that cost you?
- What happens when a worker is `kill -9`'d mid-job?
- Why is the lease duration per handler rather than global?
- Why is the attempt counted at claim time and not refunded on reclaim?
- Why is jitter mandatory? Why *full* jitter?
- What breaks if backoff is computed in `long` instead of `double`?
- Transient vs permanent failure — give me three of each and justify them.
- Why is a DEAD job parked rather than deleted?
- Why materialise cron occurrences ahead of time instead of firing a timer?
- Your leader election isn't consensus. Why is that acceptable here, and when would it not be?
- This queue is at-least-once. Why can't it be exactly-once?
- Which single metric tells you the queue is unhealthy, and why isn't it queue size?
