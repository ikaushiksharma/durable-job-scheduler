package com.portfolio.scheduler.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import java.time.Duration;
import java.time.Instant;

/**
 * A unit of background work.
 *
 * <p>Notice there is no {@code @Version} column. Optimistic locking would be the wrong tool here:
 * concurrency is resolved by {@code SELECT ... FOR UPDATE SKIP LOCKED} at claim time, so two workers
 * can never hold the same row. Adding a version would only introduce spurious conflicts between the
 * worker and the reaper without adding any safety the row lock does not already provide.
 */
@Entity
@Table(name = "job")
public class Job {

    @Id
    @Column(name = "id", nullable = false, updatable = false, length = 64)
    private String id;

    @Column(name = "job_type", nullable = false, length = 128)
    private String jobType;

    @Column(name = "idempotency_key", length = 128)
    private String idempotencyKey;

    /**
     * The job payload, held as a raw JSON string.
     *
     * <p>{@code @JdbcTypeCode(SqlTypes.JSON)} is required, not decorative. Without it Hibernate
     * binds a String parameter as {@code varchar}, and Postgres refuses the implicit cast with
     * <em>"column is of type jsonb but expression is of type character varying"</em>. The annotation
     * makes the driver send it as a JSON-typed parameter instead.
     *
     * <p>Kept as {@code jsonb} rather than {@code text} because it earns its keep operationally: an
     * on-call engineer can query {@code payload->>'customerId'} directly against the dead letter
     * queue, and a GIN index can be added later without a migration of the column type.
     */
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private String payload = "{}";

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private JobStatus status = JobStatus.PENDING;

    /** Lower runs first. Ties broken by {@code run_at}, so priority never causes starvation. */
    @Column(name = "priority", nullable = false)
    private int priority = 100;

    /**
     * When the job becomes eligible.
     *
     * <p>One column expresses delayed execution, retry backoff, and cron materialisation. That is
     * why the queue needs no separate timer: "run later" and "retry later" are the same thing.
     */
    @Column(name = "run_at", nullable = false)
    private Instant runAt = Instant.now();

    @Column(name = "attempts", nullable = false)
    private int attempts;

    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts = 5;

    /**
     * Lease expiry while RUNNING.
     *
     * <p>A worker that is killed mid-job cannot clean up after itself, so the row would stay RUNNING
     * forever. The lease is the timeout that lets a reaper distinguish "still working" from "died
     * holding the job" without any heartbeat protocol between processes.
     */
    @Column(name = "leased_until")
    private Instant leasedUntil;

    @Column(name = "leased_by", length = 128)
    private String leasedBy;

    @Column(name = "last_error", columnDefinition = "text")
    private String lastError;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt = Instant.now();

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "cron_schedule_id", length = 64)
    private String cronScheduleId;

    @Column(name = "scheduled_for")
    private Instant scheduledFor;

    protected Job() {
    }

    public static Job create(String id, String jobType, String payload, Instant runAt,
                             int maxAttempts, int priority, String idempotencyKey) {
        var job = new Job();
        job.id = id;
        job.jobType = jobType;
        job.payload = payload == null ? "{}" : payload;
        job.runAt = runAt == null ? Instant.now() : runAt;
        job.maxAttempts = maxAttempts;
        job.priority = priority;
        job.idempotencyKey = idempotencyKey;
        job.status = JobStatus.PENDING;
        return job;
    }

    /**
     * Creates a job representing one occurrence of a cron schedule.
     *
     * <p>{@code scheduledFor} doubles as {@code runAt} — the occurrence time IS when it should run —
     * and is stored separately because the unique index on {@code (cron_schedule_id, scheduled_for)}
     * needs a value that never changes. A retry moves {@code run_at}; it must not move the identity
     * of the occurrence, or the duplicate protection would evaporate on the first retry.
     */
    public static Job forCronOccurrence(String id, String jobType, String payload, Instant scheduledFor,
                                        int maxAttempts, int priority, String scheduleId) {
        var job = create(id, jobType, payload, scheduledFor, maxAttempts, priority, null);
        job.cronScheduleId = scheduleId;
        job.scheduledFor = scheduledFor;
        return job;
    }

    /** Marks the job claimed by a worker for the duration of the lease. */
    public void claim(String workerId, Duration leaseDuration, Instant now) {
        this.status = JobStatus.RUNNING;
        this.leasedBy = workerId;
        this.leasedUntil = now.plus(leaseDuration);
        this.attempts++;
        this.updatedAt = now;
    }

    /** Extends the lease for a long-running job — the heartbeat that says "still alive". */
    public void renewLease(Duration leaseDuration, Instant now) {
        this.leasedUntil = now.plus(leaseDuration);
        this.updatedAt = now;
    }

    /** The attempt number matters: all threads of one instance share the same worker id. */
    public boolean isLeasedBy(String workerId, int attempt) {
        return status == JobStatus.RUNNING && workerId.equals(leasedBy) && attempts == attempt;
    }

    public void succeed(Instant now) {
        this.status = JobStatus.SUCCEEDED;
        this.completedAt = now;
        this.leasedUntil = null;
        this.leasedBy = null;
        this.lastError = null;
        this.updatedAt = now;
    }

    /**
     * Records a failed attempt and decides whether to retry.
     *
     * @param nextRunAt when to retry; ignored if the budget is exhausted
     * @return true if the job will be retried, false if it is now DEAD
     */
    public boolean fail(String error, Instant nextRunAt, Instant now) {
        this.lastError = truncate(error);
        this.leasedUntil = null;
        this.leasedBy = null;
        this.updatedAt = now;

        if (attempts >= maxAttempts) {
            // Parked, never deleted. The payload survives so an operator can diagnose and replay.
            this.status = JobStatus.DEAD;
            this.completedAt = now;
            return false;
        }

        this.status = JobStatus.PENDING;
        this.runAt = nextRunAt;
        return true;
    }

    /**
     * Parks the job immediately, without consuming the remaining retry budget.
     *
     * <p>Used for permanent failures — an unregistered job type, a malformed payload, an HTTP 400.
     * Retrying those cannot help, and letting them exhaust the budget naturally would delay the
     * dead-letter state by up to {@code maxAttempts * maxBackoff} while occupying worker capacity
     * that real work needs.
     */
    public void markDead(String error, Instant now) {
        this.status = JobStatus.DEAD;
        this.lastError = truncate(error);
        this.leasedUntil = null;
        this.leasedBy = null;
        this.completedAt = now;
        this.updatedAt = now;
    }

    /**
     * Returns an abandoned job to the queue after its lease expired.
     *
     * <p>The attempt has already been counted (it was incremented at claim time), so a job whose
     * worker keeps crashing still exhausts its budget and eventually goes DEAD rather than being
     * retried forever. That is the poison-pill guard for crashes rather than exceptions.
     */
    public boolean reclaim(String reason, Instant nextRunAt, Instant now) {
        return fail(reason, nextRunAt, now);
    }

    public void cancel(Instant now) {
        if (status != JobStatus.PENDING) {
            throw new IllegalStateException("Only PENDING jobs can be cancelled, was " + status);
        }
        this.status = JobStatus.CANCELLED;
        this.completedAt = now;
        this.updatedAt = now;
    }

    /** Returns a DEAD job to the queue with a fresh budget. The operator replay path. */
    public void replay(Instant now) {
        if (status != JobStatus.DEAD && status != JobStatus.CANCELLED) {
            throw new IllegalStateException("Only DEAD or CANCELLED jobs can be replayed, was " + status);
        }
        this.status = JobStatus.PENDING;
        this.attempts = 0;
        this.runAt = now;
        this.completedAt = null;
        this.lastError = null;
        this.updatedAt = now;
    }

    public boolean isLeaseExpired(Instant now) {
        return status == JobStatus.RUNNING && leasedUntil != null && leasedUntil.isBefore(now);
    }

    private static String truncate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() <= 4000 ? value : value.substring(0, 4000);
    }

    public String getId() {
        return id;
    }

    public String getJobType() {
        return jobType;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getPayload() {
        return payload;
    }

    public JobStatus getStatus() {
        return status;
    }

    public int getPriority() {
        return priority;
    }

    public Instant getRunAt() {
        return runAt;
    }

    public int getAttempts() {
        return attempts;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public Instant getLeasedUntil() {
        return leasedUntil;
    }

    public String getLeasedBy() {
        return leasedBy;
    }

    public String getLastError() {
        return lastError;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public String getCronScheduleId() {
        return cronScheduleId;
    }

    public Instant getScheduledFor() {
        return scheduledFor;
    }
}
