-- ============================================================================
-- Durable job queue in PostgreSQL.
--
-- WHY A DATABASE QUEUE RATHER THAN A BROKER
--
-- The decisive advantage: a job can be ENQUEUED IN THE SAME TRANSACTION as the business write that
-- causes it. "Create the order AND schedule its confirmation email" becomes atomic, with no outbox
-- and no two-phase commit. With RabbitMQ or SQS those are two systems and the dual-write problem
-- returns immediately.
--
-- Other real advantages: exact-once claim semantics via row locks, arbitrary SQL for querying and
-- operating the queue, transactional retry bookkeeping, and no extra infrastructure to run.
--
-- Where a broker wins: fan-out to many independent consumer groups, cross-datacentre replication,
-- and throughput far beyond a single Postgres primary. This design targets thousands of jobs per
-- second, which covers the overwhelming majority of background work.
-- ============================================================================

CREATE TABLE job (
    id             VARCHAR(64) PRIMARY KEY,
    job_type       VARCHAR(128) NOT NULL,

    -- Optional application-supplied key that makes enqueueing idempotent. A UNIQUE partial index
    -- below turns "did my enqueue succeed?" from unanswerable into a no-op on retry.
    idempotency_key VARCHAR(128),

    payload        JSONB       NOT NULL DEFAULT '{}'::jsonb,
    status         VARCHAR(16) NOT NULL,
    priority       INT         NOT NULL DEFAULT 100,

    -- The scheduling clock. A job becomes eligible when run_at <= now(). Delayed jobs, retries with
    -- backoff, and cron materialisation are all just different values of this one column, which is
    -- why the queue needs no separate timer mechanism.
    run_at         TIMESTAMPTZ NOT NULL,

    attempts       INT         NOT NULL DEFAULT 0,
    max_attempts   INT         NOT NULL DEFAULT 5,

    -- Crash recovery. A worker that dies mid-job leaves the row RUNNING forever unless something
    -- reclaims it. The reaper returns rows whose lease has expired; the lease is what distinguishes
    -- "still working" from "died holding the job".
    leased_until   TIMESTAMPTZ,
    leased_by      VARCHAR(128),

    last_error     TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at   TIMESTAMPTZ,

    -- Links a materialised run back to its schedule. Also prevents duplicate materialisation.
    cron_schedule_id VARCHAR(64),
    scheduled_for  TIMESTAMPTZ,

    CONSTRAINT chk_job_status CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','DEAD','CANCELLED'))
);

-- THE hot query: "oldest eligible job, highest priority first".
--
-- A PARTIAL index (WHERE status = 'PENDING') is what keeps this fast forever. The table accumulates
-- millions of SUCCEEDED rows, but the index the poller scans contains only work that is actually
-- waiting, so it stays small and cache-resident regardless of history. A full index would grow
-- without bound and slowly turn every claim into a disk read.
CREATE INDEX idx_job_claimable ON job (priority, run_at, id) WHERE status = 'PENDING';

-- Supports the reaper: find RUNNING jobs whose lease has expired.
CREATE INDEX idx_job_expired_lease ON job (leased_until) WHERE status = 'RUNNING';

-- Idempotent enqueue. Partial so that NULL keys (the common case) cost nothing and do not collide
-- with each other -- in SQL, NULL != NULL, but a partial index makes the intent explicit.
CREATE UNIQUE INDEX uq_job_idempotency ON job (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- One run per (schedule, scheduled_for). This is what makes cron materialisation safe when several
-- instances race: the second insert simply fails the constraint.
CREATE UNIQUE INDEX uq_job_cron_occurrence ON job (cron_schedule_id, scheduled_for)
    WHERE cron_schedule_id IS NOT NULL;

CREATE INDEX idx_job_type_status ON job (job_type, status);
CREATE INDEX idx_job_completed ON job (completed_at) WHERE status IN ('SUCCEEDED','DEAD');


CREATE TABLE cron_schedule (
    id             VARCHAR(64) PRIMARY KEY,
    name           VARCHAR(128) NOT NULL UNIQUE,
    job_type       VARCHAR(128) NOT NULL,
    cron_expression VARCHAR(128) NOT NULL,
    timezone       VARCHAR(64)  NOT NULL DEFAULT 'UTC',
    payload        JSONB        NOT NULL DEFAULT '{}'::jsonb,
    enabled        BOOLEAN      NOT NULL DEFAULT true,
    max_attempts   INT          NOT NULL DEFAULT 5,
    priority       INT          NOT NULL DEFAULT 100,

    -- Watermark of the last occurrence materialised. Materialisation walks forward from here, so a
    -- scheduler that was down for an hour catches up deterministically instead of either skipping
    -- the missed runs or firing them all at once from an unknown starting point.
    last_materialised_for TIMESTAMPTZ,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX idx_cron_enabled ON cron_schedule (enabled) WHERE enabled = true;


-- Leader election by lease.
--
-- Single-row table, updated conditionally. Cron materialisation must run on exactly ONE instance:
-- if every replica materialised the same schedule, each occurrence would be enqueued N times.
-- (The unique index on (cron_schedule_id, scheduled_for) is the safety net; the lease is the
-- mechanism that stops N-1 instances doing pointless work and contending on that constraint.)
CREATE TABLE leader_lease (
    lease_name  VARCHAR(64) PRIMARY KEY,
    holder      VARCHAR(128),
    acquired_at TIMESTAMPTZ,
    expires_at  TIMESTAMPTZ
);

INSERT INTO leader_lease (lease_name, holder, acquired_at, expires_at)
VALUES ('cron-materialiser', NULL, NULL, NULL);


-- Execution history, kept separately from the job row.
--
-- The job row holds CURRENT state; this holds WHAT HAPPENED. Separating them means a retry does not
-- overwrite the record of why the previous attempt failed -- which is exactly the information
-- needed when diagnosing a job that has failed four times for four different reasons.
CREATE TABLE job_attempt (
    id          BIGSERIAL PRIMARY KEY,
    job_id      VARCHAR(64) NOT NULL REFERENCES job (id) ON DELETE CASCADE,
    attempt     INT         NOT NULL,
    worker_id   VARCHAR(128),
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    outcome     VARCHAR(16) NOT NULL,
    error       TEXT,

    CONSTRAINT chk_attempt_outcome CHECK (outcome IN ('SUCCEEDED','FAILED','TIMED_OUT','LEASE_LOST'))
);

CREATE INDEX idx_attempt_job ON job_attempt (job_id, attempt);
