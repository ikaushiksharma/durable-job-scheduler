package com.portfolio.scheduler.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.scheduler.cron.CronSchedule;
import com.portfolio.scheduler.domain.Job;
import com.portfolio.scheduler.domain.JobStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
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
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final Counter enqueuedCounter;
    private final Counter deduplicatedCounter;

    public JobQueue(JobRepository jobs, ObjectMapper objectMapper, Clock clock,
                    MeterRegistry meterRegistry) {
        this.jobs = jobs;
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
        if (idempotencyKey != null) {
            var existing = jobs.findByIdempotencyKey(idempotencyKey).orElse(null);
            if (existing != null) {
                deduplicatedCounter.increment();
                log.debug("Enqueue suppressed: idempotency key '{}' already maps to job {}",
                        idempotencyKey, existing.getId());
                return existing;
            }
        }

        Instant runAt = clock.instant().plus(delay == null ? Duration.ZERO : delay);
        var job = Job.create(UUID.randomUUID().toString(), jobType, toJson(payload),
                runAt, 5, 100, idempotencyKey);

        try {
            var saved = jobs.saveAndFlush(job);
            enqueuedCounter.increment();
            return saved;
        } catch (DataIntegrityViolationException e) {
            // Lost the race on the unique index: another caller inserted the same key between our
            // check and our insert. Returning their job is the correct idempotent outcome.
            if (idempotencyKey != null) {
                deduplicatedCounter.increment();
                return jobs.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> e);
            }
            throw e;
        }
    }

    /** Full control over attempts and priority. */
    @Transactional(propagation = Propagation.REQUIRED)
    public Job enqueue(String jobType, Object payload, Duration delay, String idempotencyKey,
                       int maxAttempts, int priority) {
        Instant runAt = clock.instant().plus(delay == null ? Duration.ZERO : delay);
        var job = Job.create(UUID.randomUUID().toString(), jobType, toJson(payload),
                runAt, maxAttempts, priority, idempotencyKey);
        enqueuedCounter.increment();
        return jobs.save(job);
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
        try {
            var job = Job.forCronOccurrence(UUID.randomUUID().toString(), schedule.getJobType(),
                    schedule.getPayload(), scheduledFor, schedule.getMaxAttempts(),
                    schedule.getPriority(), schedule.getId());
            jobs.saveAndFlush(job);
            enqueuedCounter.increment();
            return true;
        } catch (DataIntegrityViolationException e) {
            // The unique index on (cron_schedule_id, scheduled_for) did its job. Expected, not an
            // error: it is what makes materialisation safe under a split-brain leadership window.
            log.debug("Occurrence {} for schedule '{}' already exists",
                    scheduledFor, schedule.getName());
            return false;
        }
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
