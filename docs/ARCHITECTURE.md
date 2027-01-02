# Architecture — Durable Job Scheduler

## 1. Why a database queue rather than a broker

The decisive advantage is **transactional enqueue**:

```java
@Transactional
public void placeOrder(Order order) {
    orderRepository.save(order);                            // business state
    jobQueue.enqueue("send-confirmation-email", payload);   // the job
}                                                           // both commit, or neither
```

With RabbitMQ, SQS, or Kafka these are two systems with no shared transaction, and the dual-write
problem appears immediately: crash in between and you get either an order nobody was told about, or
an email for an order that does not exist. Solving it needs an outbox and a relay — exactly what
App 2 in this portfolio builds. Here it is simply a second `INSERT`.

| | Database queue | Message broker |
|---|---|---|
| Transactional with business writes | **yes** | no — needs an outbox |
| Exactly-once claim | **yes** (row locks) | no (visibility timeouts) |
| Query/operate the queue with SQL | **yes** | limited tooling |
| Extra infrastructure | none | a broker to run and upgrade |
| Fan-out to many consumer groups | poor | **excellent** |
| Throughput ceiling | thousands/sec | millions/sec |
| Cross-datacentre replication | hard | **built in** |

This design targets thousands of jobs per second, which covers the overwhelming majority of
background work. Beyond that, or when fan-out is the requirement, a broker is the right tool.

## 2. Claiming: `SKIP LOCKED` is the whole design

Three ways to hand a row to exactly one worker:

```sql
-- 1. Naive. BROKEN.
SELECT * FROM job WHERE status='PENDING' LIMIT 10;
UPDATE job SET status='RUNNING' WHERE id = ?;
--    Two workers read the same row and both run the job.
--    In a job queue that means the customer is charged twice or emailed twice.

-- 2. FOR UPDATE. Correct but does not scale.
SELECT * FROM job WHERE status='PENDING' LIMIT 10 FOR UPDATE;
--    Worker 2 BLOCKS on worker 1's locked rows. Adding workers adds zero throughput;
--    the pool is silently serialised.

-- 3. FOR UPDATE SKIP LOCKED. Chosen.
SELECT * FROM job WHERE status='PENDING' AND run_at <= now()
 ORDER BY priority, run_at, id LIMIT 10 FOR UPDATE SKIP LOCKED;
--    Worker 2 steps over locked rows and claims different ones immediately.
--    Correct AND linearly scalable.
```

`SkipLockedClaimTest` fires **16 workers at 200 jobs** and asserts every job was claimed exactly
once — zero duplicates, zero losses.

### The index that makes it fast forever

```sql
CREATE INDEX idx_job_claimable ON job (priority, run_at, id) WHERE status = 'PENDING';
```

**Partial** is what matters. The table accumulates millions of `SUCCEEDED` rows, but this index
contains only work that is actually waiting, so it stays small and cache-resident regardless of
history. A full index would grow without bound and slowly turn every claim into a disk read. The
column order matches the `ORDER BY` exactly, so the claim is an index scan rather than a sort.

## 3. Execution happens OUTSIDE the claiming transaction

```
TX 1:  SELECT ... FOR UPDATE SKIP LOCKED  →  mark RUNNING, set lease  →  COMMIT
       ── handler runs here, with NO database transaction open ──
TX 2:  mark SUCCEEDED / schedule retry  →  COMMIT
```

Holding the claiming transaction across the handler would keep a row lock **and a pooled
connection** for the whole job. A five-minute HTTP call would hold a connection for five minutes; a
few dozen concurrent jobs would exhaust the pool and stall every other query in the application —
including the claims themselves. Long transactions also block vacuum and inflate table bloat.

The cost: a crash between TX 1 and TX 2 leaves the row `RUNNING`. That is what the lease is for.

## 4. Leases and crash recovery

A worker killed by an OOM, a pod eviction, or `kill -9` cannot clean up after itself. Without a
reaper its job stays `RUNNING` forever — **silently lost**, with the queue still looking healthy.
That is the worst failure mode a job system can have, because nothing reports it.

```
claim  →  leased_until = now + handler.leaseDuration()
             │
             ├── worker completes  →  lease cleared, job terminal
             └── worker dies       →  lease lapses
                                       │
                     LeaseReaper:  SELECT ... WHERE status='RUNNING'
                                     AND leased_until < now()
                                     FOR UPDATE SKIP LOCKED
                                       │
                                   back to PENDING, with backoff
```

**The lease duration is per handler**, and a single global value is wrong in both directions:

| Handler | Lease | Why |
|---|---|---|
| `send-email` | 60s | Fast. A dead worker's jobs recover in seconds. |
| `generate-report` | 30m | Legitimately slow. A 60s lease would reclaim it *while it is still running*, producing two concurrent executions and two reports. |

**The attempt is not refunded on reclaim.** The counter increments at *claim* time, so a job that
reliably kills its worker still exhausts its budget and goes `DEAD`. Refunding would let a genuine
poison pill — a payload that OOMs the process — cycle forever, taking down a worker each pass.

## 5. Retry: exponential backoff with full jitter

```java
delay = random(0, min(base * multiplier^(attempt-1), maxDelay))
```

**Why exponential:** a fixed interval hammers a struggling dependency at a constant rate and
prevents it recovering.

**Why jitter is not optional:**

```
no jitter:     ████        ████        ████        ← 1000 jobs retry in lockstep, forever
full jitter:   ▁▂▁▃▂▁▂▃▁▂  ▂▁▃▁▂▂▃▁▂▁  ▁▃▂▁▂▁▃▂▁  ← spread across the window
```

Without it, jobs that failed together retry together and repeatedly re-kill the dependency the
instant it recovers. The synchronisation never breaks up on its own.

**Why full jitter specifically:** AWS's analysis of `random(0, backoff)` versus equal jitter
(`backoff/2 + random(0, backoff/2)`) versus none finds full jitter gives both the lowest completion
time and the fewest total calls. It spreads the herd most aggressively, which is what matters when
the dependency is already down.

**Why the cap and the `double` maths:** uncapped doubling reaches absurd delays (attempt 20 ≈ 12
days). And computing in `long` overflows around attempt 62, wrapping to a **negative** duration — a
job retried immediately and forever, the exact opposite of backoff. `BackoffPolicyTest` asserts
bounded behaviour at `Integer.MAX_VALUE`.

## 6. Transient vs permanent failure

| Failure | Class | Reasoning |
|---|---|---|
| Connection refused | transient | The service may come back |
| HTTP 503 | transient | Explicitly temporary |
| Timeout | transient | May succeed when load drops |
| Malformed payload | **permanent** | The bytes will never change |
| HTTP 400 / 422 | **permanent** | The request is invalid, not the timing |
| No handler registered | **permanent** | Waiting will not register one |
| Referenced entity deleted | **permanent** | It is not coming back |

Retrying a permanent failure is pure waste: it consumes worker capacity, delays real work, and takes
up to `maxAttempts × maxBackoff` to reach the dead-letter state it was always going to reach. Failing
fast puts the job in front of an operator immediately, which is the only thing that can resolve it.

## 7. The dead letter queue

```
attempts exhausted  →  DEAD  →  parked, payload preserved, NEVER deleted
                                    │
                          GET  /admin/dead          inspect
                          POST /admin/dead/replay   replay after fixing the cause
```

Silently dropping exhausted jobs is how a queue quietly loses work. And a DLQ nobody can inspect or
replay is just a slower way of dropping it — which is why the replay endpoint is part of the design
rather than a later addition. The cleanup job deliberately deletes `SUCCEEDED` rows only; deleting
`DEAD` ones would destroy the exact evidence an operator needs.

## 8. Cron: materialise ahead, do not fire on a timer

The naive design keeps an in-memory timer per schedule. That loses every occurrence during a restart
or deploy, and makes "did the 03:00 job run?" unanswerable.

Instead, occurrences become **real job rows created in advance** with a future `run_at`:

```
now ──────────────────────────────► look-ahead horizon (5m)
     │        │        │        │
   09:01    09:02    09:03    09:04     ← job rows already exist
     ▲
   watermark advances as they are created
```

A scheduler outage shorter than the look-ahead causes **no missed runs at all** — the rows are
already there and workers pick them up when their time arrives.

### Bounded catch-up

A scheduler down for a week would otherwise materialise every missed minute at once: ten thousand
jobs firing simultaneously, which is usually far worse than the missed runs. `maxCatchUpOccurrences`
caps the burst, and the skip is **logged and counted** rather than silently discarded — a quiet
truncation looks identical to "nothing was due".

### Duplicate protection is structural

```sql
CREATE UNIQUE INDEX uq_job_cron_occurrence ON job (cron_schedule_id, scheduled_for)
    WHERE cron_schedule_id IS NOT NULL;
```

The same occurrence cannot be enqueued twice even if two instances briefly both believe they lead.
`scheduled_for` is stored separately from `run_at` precisely because a retry moves `run_at` — it must
not move the *identity* of the occurrence, or the protection would evaporate on the first retry.

### Timezone is stored, not assumed

"Run at 09:00" almost always means 09:00 *for the business*. A schedule stored in UTC silently shifts
by an hour twice a year in any zone with daylight saving.

## 9. Leader election

Cron materialisation must run on exactly one instance. Election is a single conditional `UPDATE`:

```sql
UPDATE leader_lease
   SET holder = :me, expires_at = :now + :lease
 WHERE lease_name = :name
   AND (holder IS NULL          -- nobody has ever held it
     OR holder = :me            -- we hold it: this is a RENEWAL
     OR expires_at < :now);     -- the previous holder lapsed: takeover
```

Postgres serialises concurrent updates to the same row, so exactly one transaction sees a row count
of 1 — there is no read-then-write race to lose. `LeaderElectionTest` starts **20 instances
simultaneously** and asserts exactly one wins.

The `holder = :me` branch is load-bearing: without it an incumbent could not extend its own lease and
leadership would flap every lease period.

### The honest safety argument

**This is not consensus.** A leader whose process freezes past its lease expiry (a long GC pause, a
hypervisor stall) can wake up still believing it leads while another instance has taken over — the
classic split-brain window.

That is tolerable **only because the guarded work is idempotent at the storage layer**: the unique
index makes a duplicate materialisation a failed insert. The lease is an optimisation that stops N-1
instances doing pointless work and contending on that constraint; **the constraint is what
guarantees correctness.** Guarding non-idempotent work this way would be a genuine bug, and that is
when ZooKeeper or etcd becomes the right answer.

## 10. At-least-once, stated honestly

```
handler.handle(job);      ← the email is sent
[process killed]
markSucceeded(job);       ← never runs
→ lease expires → reclaimed → the email is sent again
```

Closing that window would require the side effect and the status update to share a transaction,
which is impossible when the side effect is an HTTP call to a payment provider. So the queue is
honest about at-least-once and pushes idempotency to the **handler**, where the domain knowledge to
achieve it actually lives: a payment handler uses an idempotency key, an email handler dedupes on a
message id.

## 11. Two framework traps avoided by construction

Both produce code that *looks* correct and silently does nothing:

- **`@Transactional` self-invocation.** `CronScheduleRunner` is a separate bean from
  `CronMaterialiser`, and `WorkerPool` from `JobExecutor`. A `@Scheduled` method calling
  `this.transactionalMethod()` bypasses the Spring proxy and runs with **no transaction**.
- **Hard dependency on a conditional bean.** `AdminController` takes an
  `ObjectProvider<CronScheduleRunner>` because that bean is `@ConditionalOnProperty`. A direct
  dependency would make the condition unusable — disabling cron would fail the whole context.

Plus one type-mapping trap: `@JdbcTypeCode(SqlTypes.JSON)` is required on the payload field, or
Hibernate binds the String as `varchar` and Postgres refuses the implicit cast to `jsonb`.

## 12. Operating it

| Metric | Healthy | Meaning when not |
|---|---|---|
| `oldestPendingAgeSeconds` | low, flat | **The metric that matters.** Total queue size includes future-scheduled jobs and stays flat while workers fall behind; this does not. |
| `scheduler_jobs_reclaimed_total` | ~0 | Workers are dying, or a lease is too short for its handler |
| `scheduler_job_outcome{outcome="dead"}` | ~0 | Jobs exhausting retries — check the DLQ |
| `scheduler_cron_skipped_total` | 0 | Catch-up cap hit; the scheduler is behind |
| `scheduler_cron_is_leader` | exactly one instance at 1 | Zero means cron is not running at all |
| `scheduler_worker_active_jobs` | < concurrency | Saturated at the limit means scale out |

### Scaling

| Bottleneck | Signal | Response |
|---|---|---|
| Worker throughput | `active_jobs` pinned at concurrency | More instances — `SKIP LOCKED` scales linearly |
| Claim contention | claim latency rising | Claim several jobs per query, but only once each one renews its own lease |
| Connection pool | workers blocked acquiring | Pool must exceed concurrency (claim + record) |
| Postgres write throughput | ~thousands/sec | Partition `job` by type, or move to a broker |

## 13. Decision summary

| Decision | Alternative rejected | Reasoning |
|---|---|---|
| Database queue | broker | Transactional enqueue with business writes; no outbox needed |
| `FOR UPDATE SKIP LOCKED` | plain `SELECT`; `FOR UPDATE` | Correct *and* horizontally scalable |
| Partial index on PENDING | full index | Index size tracks pending work, not table history |
| Execute outside the transaction | hold the lock | A five-minute job would hold a connection for five minutes |
| Lease + reaper | rely on cleanup | A `kill -9` cannot run cleanup code |
| Per-handler lease | one global timeout | Wrong in both directions for fast and slow jobs |
| Attempt counted at claim | count on failure | Crashes and exceptions converge on the same budget |
| Full jitter | none / equal jitter | Breaks up the thundering herd most aggressively |
| `double` backoff maths | `long` | Overflow wraps to a negative delay — infinite instant retry |
| Permanent-failure fast path | retry everything | Retrying an HTTP 400 is pure waste |
| DEAD parked, never deleted | drop exhausted jobs | Silent loss with no signal |
| Materialise cron ahead | in-memory timer | Restarts stop losing occurrences |
| Bounded catch-up | replay everything | A week of downtime becomes a thundering herd |
| Unique `(schedule, scheduled_for)` | rely on leadership | Structural protection under split-brain |
| Store the timezone | assume UTC | DST silently shifts business schedules twice a year |
| Lease-based leader | ZooKeeper/etcd | Sufficient when the guarded work is idempotent |
| No `@Version` on Job | optimistic locking | Row locks already serialise claims; a version adds spurious conflicts |
| `jsonb` payload | `text` | An on-call engineer can query `payload->>'customerId'` against the DLQ |
