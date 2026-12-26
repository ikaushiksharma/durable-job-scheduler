package com.portfolio.scheduler.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.scheduler.cron.CronSchedule;
import com.portfolio.scheduler.domain.Job;
import com.portfolio.scheduler.domain.JobStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * The public API for putting work into the queue.
 *
 * <p><b>The defining advantage of a database queue.</b> {@link #enqueue} joins the caller's existing
 * transaction ({@code Propagation.REQUIRED}), so this is atomic:
 *
 * <pre>{@code
 * @Transactional
 * public void placeOrder(Order order) {
 *     orderRepository.save(order);                              // business state
 *     jobQueue.enqueue("send-confirmation-email", payload);     // the job
 * }                                                             // both commit, or neither
 * }</pre>
 *
 * <p>With RabbitMQ or SQS these are two systems with no shared transaction, and the dual-write
 * problem appears immediately: crash between them and you either have an order nobody was told about
 * or an email for an order that does not exist. Solving that requires an outbox pattern and a relay
 * (exactly what App 2 in this portfolio builds). Here it is simply a second {@code INSERT}.
 */
@Service
public class JobQueue {

    private static final Logger log = LoggerFactory.getLogger(JobQueue.class);

    private final JobRepository jobs;
    private final JdbcTemplate jdbc;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final Counter enqueuedCounter;
    private final Counter deduplicatedCounter;

    public JobQueue(JobRepository jobs, JdbcTemplate jdbc, ObjectMapper objectMapper, Clock clock,
                    MeterRegistry meterRegistry) {
        this.jobs = jobs;
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.enqueuedCounter = Counter.builder("scheduler.jobs.enqueued").register(meterRegistry);
        this.deduplicatedCounter = Counter.builder("scheduler.jobs.deduplicated")
                .description("Enqueue calls suppressed by an existing idempotency key")
                .register(meterRegistry);
    }

    /** Enqueues for immediate execution, joining the caller's transaction. */
    @Transactional(propagation = Propagation.REQUIRED)
    public Job enqueue(String jobType, Object payload) {
        return enqueue(jobType, payload, Duration.ZERO, null);
    }

    /** Enqueues for execution after a delay. */
    @Transactional(propagation = Propagation.REQUIRED)
    public Job enqueueIn(String jobType, Object payload, Duration delay) {
        return enqueue(jobType, payload, delay, null);
    }

    /**
     * Enqueues with an idempotency key.
     *
     * <p>Turns "did my enqueue succeed?" from unanswerable into a no-op on retry. A caller that
     * times out and retries gets the existing job back instead of creating a duplicate — the same
     * problem, and the same solution, as an idempotent HTTP endpoint.
     */
    @Transactional(propagation = Propagation.REQUIRED)
    public Job enqueue(String jobType, Object payload, Duration delay, String idempotencyKey) {
        return enqueue(jobType, payload, delay, idempotencyKey, 5, 100);
    }

    /** Full control over attempts and priority. */
    @Transactional(propagation = Propagation.REQUIRED)
    public Job enqueue(String jobType, Object payload, Duration delay, String idempotencyKey,
                       int maxAttempts, int priority) {
        Instant runAt = clock.instant().plus(delay == null ? Duration.ZERO : delay);
        var job = Job.create(UUID.randomUUID().toString(), jobType, toJson(payload),
                runAt, maxAttempts, priority, idempotencyKey);
        if (insertIfAbsent(job)) {
            return jobs.findById(job.getId()).orElseThrow();
        }
        log.debug("Enqueue suppressed: idempotency key '{}' already has a job", idempotencyKey);
        deduplicatedCounter.increment();
        return jobs.findByIdempotencyKey(idempotencyKey).orElseThrow();
    }

    /**
     * Creates one cron occurrence.
     *
     * <p>{@code REQUIRES_NEW} so that a duplicate — the expected outcome when two instances race —
     * rolls back only this insert. Sharing the materialiser's transaction would mark it
     * rollback-only and abandon every other occurrence in the same pass.
     *
     * @return true if a row was created, false if the occurrence already existed
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean enqueueCronOccurrence(CronSchedule schedule, Instant scheduledFor) {
        var job = Job.forCronOccurrence(UUID.randomUUID().toString(), schedule.getJobType(),
                schedule.getPayload(), scheduledFor, schedule.getMaxAttempts(),
                schedule.getPriority(), schedule.getId());
        return insertIfAbsent(job);
    }

    /**
     * Inserts the job unless its idempotency key or cron occurrence already exists.
     *
     * <p>{@code ON CONFLICT DO NOTHING} rather than catching the constraint violation: once a
     * statement fails, Postgres refuses everything else in that transaction, so a caught duplicate
     * could neither look up the existing job nor commit.
     */
    private boolean insertIfAbsent(Job job) {
        int inserted = jdbc.update("""
                INSERT INTO job (id, job_type, idempotency_key, payload, status, priority, run_at,
                                 max_attempts, created_at, updated_at, cron_schedule_id, scheduled_for)
                VALUES (?, ?, ?, ?::jsonb, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT DO NOTHING
                """,
                job.getId(), job.getJobType(), job.getIdempotencyKey(), job.getPayload(),
                job.getStatus().name(), job.getPriority(), timestamp(job.getRunAt()),
                job.getMaxAttempts(), timestamp(job.getCreatedAt()), timestamp(job.getCreatedAt()),
                job.getCronScheduleId(), timestamp(job.getScheduledFor()));
        if (inserted == 1) {
            enqueuedCounter.increment();
        }
        return inserted == 1;
    }

    private static Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    @Transactional
    public void cancel(String jobId) {
        jobs.findById(jobId).ifPresent(job -> job.cancel(clock.instant()));
    }

    /** Returns a DEAD job to the queue with a fresh attempt budget. */
    @Transactional
    public void replay(String jobId) {
        jobs.findById(jobId).ifPresent(job -> {
            job.replay(clock.instant());
            log.info("Job {} replayed by operator", jobId);
        });
    }

    /** Bulk replay of the dead letter queue, once the underlying cause is fixed. */
    @Transactional
    public int replayDead(int limit) {
        var dead = jobs.findByStatusOrderByRunAtAsc(JobStatus.DEAD,
                org.springframework.data.domain.Limit.of(limit));
        Instant now = clock.instant();
        dead.forEach(job -> job.replay(now));
        log.info("Replayed {} dead jobs", dead.size());
        return dead.size();
    }

    private String toJson(Object payload) {
        if (payload == null) {
            return "{}";
        }
        if (payload instanceof String s) {
            return s;
        }
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            throw new IllegalArgumentException("Job payload is not serialisable", e);
        }
    }
}
