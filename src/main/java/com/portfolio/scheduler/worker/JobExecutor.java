package com.portfolio.scheduler.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.scheduler.config.SchedulerProperties;
import com.portfolio.scheduler.domain.Job;
import com.portfolio.scheduler.domain.JobAttempt;
import com.portfolio.scheduler.handler.JobContext;
import com.portfolio.scheduler.handler.JobHandler;
import com.portfolio.scheduler.handler.JobHandlerRegistry;
import com.portfolio.scheduler.handler.PermanentJobException;
import com.portfolio.scheduler.queue.BackoffPolicy;
import com.portfolio.scheduler.queue.JobAttemptRepository;
import com.portfolio.scheduler.queue.JobRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Claims jobs, runs them, and records the outcome.
 *
 * <p>The critical structural decision is that <b>execution happens OUTSIDE the claiming
 * transaction</b>:
 *
 * <pre>
 *   TX 1:  SELECT ... FOR UPDATE SKIP LOCKED  →  mark RUNNING, set lease  →  COMMIT
 *          ── handler runs here, with NO database transaction open ──
 *   TX 2:  mark SUCCEEDED / schedule retry  →  COMMIT
 * </pre>
 *
 * <p>Holding the claiming transaction open across the handler would keep a row lock and a pooled
 * connection for the entire duration of the job. A five-minute HTTP call would hold a connection for
 * five minutes; a few dozen concurrent jobs would exhaust the pool, and every other query in the
 * application — including the claims themselves — would stall. Long-running transactions also block
 * vacuum and inflate table bloat.
 *
 * <p>The cost of releasing the lock is that a crash between TX 1 and TX 2 leaves the row RUNNING.
 * That is exactly what the lease exists for: {@code LeaseReaper} returns it to the queue once the
 * lease expires. The trade is deliberate — a bounded, self-healing stall instead of an unbounded,
 * fleet-wide one.
 */
@Component
public class JobExecutor {

    private static final Logger log = LoggerFactory.getLogger(JobExecutor.class);

    private final JobRepository jobs;
    private final JobAttemptRepository attempts;
    private final JobHandlerRegistry registry;
    private final BackoffPolicy backoff;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final SchedulerProperties properties;

    private final MeterRegistry meterRegistry;
    private final ConcurrentHashMap<String, Timer> executionTimers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> outcomeCounters = new ConcurrentHashMap<>();

    public JobExecutor(JobRepository jobs,
                       JobAttemptRepository attempts,
                       JobHandlerRegistry registry,
                       BackoffPolicy backoff,
                       ObjectMapper objectMapper,
                       Clock clock,
                       SchedulerProperties properties,
                       MeterRegistry meterRegistry) {
        this.jobs = jobs;
        this.attempts = attempts;
        this.registry = registry;
        this.backoff = backoff;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.properties = properties;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Claims up to {@code batchSize} jobs and marks them RUNNING.
     *
     * <p>{@code REQUIRES_NEW} and deliberately short: the row locks taken by {@code SKIP LOCKED} are
     * held only for the duration of this transaction, so other workers are blocked for microseconds
     * rather than for the length of a job.
     *
     * @return the claimed jobs, already marked RUNNING and committed
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<ClaimedJob> claim(String workerId, int batchSize) {
        Instant now = clock.instant();
        List<Job> claimed = jobs.claimBatch(now, batchSize);

        return claimed.stream().map(job -> {
            Duration lease = registry.find(job.getJobType())
                    .map(JobHandler::leaseDuration)
                    .orElse(properties.getWorker().getDefaultLeaseDuration());

            job.claim(workerId, lease, now);
            return new ClaimedJob(job.getId(), job.getJobType(), job.getPayload(),
                    job.getAttempts(), job.getMaxAttempts(), now);
        }).toList();
    }

    /**
     * Executes a claimed job. Runs with NO transaction open — see the class javadoc.
     *
     * @return the outcome, to be recorded by {@link #recordOutcome}
     */
    public Outcome execute(ClaimedJob claimed, String workerId) {
        var handler = registry.find(claimed.jobType()).orElse(null);

        if (handler == null) {
            // An unregistered job type will never become registered by waiting. Retrying would burn
            // the whole budget before reaching the dead-letter state it was always destined for.
            log.error("No handler registered for job type '{}' (job {})",
                    claimed.jobType(), claimed.jobId());
            return Outcome.permanentFailure(
                    "No handler registered for job type '" + claimed.jobType() + "'");
        }

        long started = System.nanoTime();
        try {
            handler.handle(new JobContext(claimed.jobId(), claimed.jobType(), claimed.payload(),
                    claimed.attempt(), claimed.maxAttempts(), objectMapper));

            timer(claimed.jobType()).record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
            return Outcome.success();

        } catch (PermanentJobException e) {
            timer(claimed.jobType()).record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
            log.warn("Job {} failed permanently: {}", claimed.jobId(), e.getMessage());
            return Outcome.permanentFailure(describe(e));

        } catch (Throwable e) {
            // Throwable, not Exception. An Error (OutOfMemory, StackOverflow, a handler's
            // NoClassDefFoundError) would otherwise escape the worker loop and kill the thread,
            // silently reducing throughput with no failure recorded against the job.
            timer(claimed.jobType()).record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
            log.warn("Job {} attempt {} failed: {}", claimed.jobId(), claimed.attempt(), e.toString());
            return Outcome.transientFailure(describe(e));
        }
    }

    /**
     * Records the result and schedules a retry if appropriate.
     *
     * <p>Its own short transaction, so a slow job never holds a connection while running.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordOutcome(ClaimedJob claimed, String workerId, Outcome outcome) {
        Instant now = clock.instant();

        var job = jobs.findByIdForUpdate(claimed.jobId()).orElse(null);
        if (job == null) {
            log.warn("Job {} disappeared before its outcome could be recorded", claimed.jobId());
            return;
        }

        // The lease may have expired while the handler ran, and another worker may own the job now.
        // Writing our result would overwrite theirs, or hand a running job to a third worker.
        if (!job.isLeasedBy(workerId, claimed.attempt())) {
            attempts.save(JobAttempt.of(job.getId(), claimed.attempt(), workerId,
                    claimed.claimedAt(), now, "LEASE_LOST", outcome.error()));
            counter(job.getJobType(), "lease_lost").increment();
            log.warn("Job {} attempt {} finished after its lease was lost; result ignored",
                    job.getId(), claimed.attempt());
            return;
        }

        if (outcome.succeeded()) {
            job.succeed(now);
            attempts.save(JobAttempt.of(job.getId(), claimed.attempt(), workerId,
                    claimed.claimedAt(), now, "SUCCEEDED", null));
            counter(job.getJobType(), "succeeded").increment();
            log.debug("Job {} succeeded on attempt {}", job.getId(), claimed.attempt());
            return;
        }

        Duration delay = Duration.ZERO;
        if (outcome.permanent()) {
            // Straight to DEAD, bypassing the remaining retry budget entirely. Retrying a permanent
            // failure is pure waste: it consumes worker capacity, delays real work, and takes up to
            // maxAttempts * maxBackoff to reach the state it was always going to reach.
            job.markDead(outcome.error(), now);
        } else {
            delay = backoff.delayFor(claimed.attempt());
            job.fail(outcome.error(), now.plus(delay), now);
        }

        attempts.save(JobAttempt.of(job.getId(), claimed.attempt(), workerId,
                claimed.claimedAt(), now, "FAILED", outcome.error()));

        if (job.getStatus() == com.portfolio.scheduler.domain.JobStatus.DEAD) {
            counter(job.getJobType(), "dead").increment();
            log.error("Job {} is DEAD after {} attempts: {}",
                    job.getId(), claimed.attempt(), outcome.error());
        } else {
            counter(job.getJobType(), "retried").increment();
            log.info("Job {} will retry (attempt {}/{}) in {}ms",
                    job.getId(), claimed.attempt(), job.getMaxAttempts(), delay.toMillis());
        }
    }

    private Timer timer(String jobType) {
        return executionTimers.computeIfAbsent(jobType, type -> Timer.builder("scheduler.job.duration")
                .tag("type", type)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry));
    }

    private Counter counter(String jobType, String outcome) {
        // Tagged by job TYPE, never by job id: one time series per id would take down the metrics
        // backend within hours.
        return outcomeCounters.computeIfAbsent(jobType + ':' + outcome,
                key -> Counter.builder("scheduler.job.outcome")
                        .tag("type", jobType).tag("outcome", outcome)
                        .register(meterRegistry));
    }

    private static String describe(Throwable e) {
        return e.getClass().getSimpleName() + ": " + e.getMessage();
    }

    /** An immutable snapshot of a claimed job, safe to carry outside the claiming transaction. */
    public record ClaimedJob(String jobId, String jobType, String payload,
                             int attempt, int maxAttempts, Instant claimedAt) {
    }

    /** The result of one execution. */
    public record Outcome(boolean succeeded, boolean permanent, String error) {

        public static Outcome success() {
            return new Outcome(true, false, null);
        }

        public static Outcome transientFailure(String error) {
            return new Outcome(false, false, error);
        }

        public static Outcome permanentFailure(String error) {
            return new Outcome(false, true, error);
        }
    }
}
