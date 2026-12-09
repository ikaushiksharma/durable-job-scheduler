package com.portfolio.scheduler.worker;

import com.portfolio.scheduler.config.SchedulerProperties;
import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.queue.BackoffPolicy;
import com.portfolio.scheduler.queue.JobRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Returns jobs abandoned by dead workers.
 *
 * <p><b>Why this component must exist.</b> Execution deliberately happens outside the claiming
 * transaction, so a worker killed mid-job (OOM, pod eviction, a hard {@code kill -9}) cannot clean
 * up after itself. Its row stays {@code RUNNING} forever, and without a reaper that job is silently
 * lost — the queue looks healthy while work quietly disappears. That is the worst failure mode a job
 * system can have, because nothing reports it.
 *
 * <p>The lease is what makes recovery possible without any cross-process heartbeat protocol: an
 * expired lease means "nobody is working on this any more".
 *
 * <p><b>The attempt is not refunded.</b> {@code reclaim} routes through the same failure path as an
 * exception, so a job that reliably kills its worker still exhausts its budget and eventually goes
 * DEAD. Refunding the attempt would let a genuine poison pill — a payload that OOMs the process —
 * cycle forever, taking down a worker each time.
 */
@Component
public class LeaseReaper {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final JobRepository jobs;
    private final BackoffPolicy backoff;
    private final Clock clock;
    private final SchedulerProperties properties;
    private final Counter reclaimedCounter;

    public LeaseReaper(JobRepository jobs, BackoffPolicy backoff, Clock clock,
                       SchedulerProperties properties, MeterRegistry meterRegistry) {
        this.jobs = jobs;
        this.backoff = backoff;
        this.clock = clock;
        this.properties = properties;
        this.reclaimedCounter = Counter.builder("scheduler.jobs.reclaimed")
                .description("Jobs returned to the queue after their worker's lease expired")
                .register(meterRegistry);
    }

    /**
     * Reclaims one batch of expired leases.
     *
     * <p>Runs on every instance, not only the leader. {@code SKIP LOCKED} makes that safe — two
     * reapers step over each other's rows rather than colliding — and it means recovery does not
     * depend on whichever instance happens to hold leadership.
     *
     * @return number of jobs reclaimed
     */
    @Transactional
    public int reap() {
        Instant now = clock.instant();
        var expired = jobs.claimExpiredLeases(now, 100);

        for (var job : expired) {
            String reason = "Lease expired; worker '" + job.getLeasedBy() + "' presumed dead";
            // Backoff applies here too: if a worker is being killed by this job, retrying instantly
            // just kills the next worker immediately.
            var delay = backoff.delayFor(job.getAttempts());
            job.reclaim(reason, now.plus(delay), now);

            reclaimedCounter.increment();
            log.warn("Reclaimed job {} from dead worker {} (attempt {}/{}), status now {}",
                    job.getId(), job.getLeasedBy(), job.getAttempts(), job.getMaxAttempts(),
                    job.getStatus());
        }

        return expired.size();
    }

    @Scheduled(fixedDelayString = "${scheduler.worker.reaper-interval:30s}")
    public void scheduledReap() {
        try {
            int reclaimed = reap();
            if (reclaimed > 0) {
                log.info("Reaper reclaimed {} abandoned jobs", reclaimed);
            }
        } catch (Exception e) {
            // Spring's scheduler stops re-running a task that throws. Swallowing keeps recovery
            // alive across transient database blips.
            log.error("Lease reaper failed", e);
        }
    }

    /** Housekeeping: drop long-finished rows so the table does not grow without bound. */
    @Scheduled(fixedDelayString = "${scheduler.cleanup-interval:3600000}")
    @Transactional
    public void cleanup() {
        try {
            Instant cutoff = clock.instant().minus(java.time.Duration.ofDays(7));
            int deleted = jobs.deleteCompletedBefore(JobStatus.SUCCEEDED, cutoff);
            if (deleted > 0) {
                log.info("Cleaned up {} completed jobs", deleted);
            }
            // DEAD jobs are deliberately NOT cleaned up here: they are the dead letter queue, and
            // deleting them would destroy the very evidence an operator needs.
        } catch (Exception e) {
            log.error("Job cleanup failed", e);
        }
    }
}
