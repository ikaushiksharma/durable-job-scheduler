package com.portfolio.scheduler.worker;

import com.portfolio.scheduler.config.SchedulerProperties;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Runs the worker threads that poll, execute, and record.
 *
 * <p>Each worker owns a simple loop: claim a job, run it, record the outcome. The loop
 * spins immediately after a non-empty poll and backs off only when the queue was empty — low latency
 * under load without hammering a quiet database twenty times a second.
 *
 * <p>Workers are platform threads, not virtual ones. There are a handful of them, they are
 * long-lived, and their blocking is dominated by the job itself rather than by thread scheduling.
 * Virtual threads solve "thousands of threads mostly blocked"; that is not this workload.
 */
@Component
@ConditionalOnProperty(name = "scheduler.worker.enabled", havingValue = "true", matchIfMissing = true)
public class WorkerPool {

    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);

    private final JobExecutor executor;
    private final SchedulerProperties properties;
    private final String instanceId;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger activeJobs = new AtomicInteger();
    private ExecutorService workers;

    public WorkerPool(JobExecutor executor,
                      SchedulerProperties properties,
                      com.portfolio.scheduler.leader.LeaderElector leaderElector,
                      MeterRegistry meterRegistry) {
        this.executor = executor;
        this.properties = properties;
        // Reuses the elector's instance id so worker ownership and leadership are attributable to
        // the same process in logs and in the leased_by column.
        this.instanceId = leaderElector.instanceId();

        meterRegistry.gauge("scheduler.worker.active_jobs", activeJobs, AtomicInteger::get);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }

        int concurrency = properties.getWorker().getConcurrency();
        workers = Executors.newFixedThreadPool(concurrency, r -> {
            Thread t = new Thread(r);
            t.setName("job-worker-" + t.threadId());
            // Daemon: a stuck worker must never prevent the JVM from exiting.
            t.setDaemon(true);
            return t;
        });

        for (int i = 0; i < concurrency; i++) {
            workers.submit(this::workLoop);
        }
        log.info("Worker pool started: {} threads, instance {}", concurrency, instanceId);
    }

    private void workLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                int processed = pollOnce();

                if (processed == 0) {
                    // Nothing to do. Sleeping only when idle keeps latency low under load while
                    // avoiding a hot poll loop against an empty queue.
                    Thread.sleep(properties.getWorker().getIdlePollInterval().toMillis());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // A worker that dies silently reduces throughput with no visible cause. Log, pause
                // briefly to avoid a tight error loop, and carry on.
                log.error("Worker loop error", e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * Claims and processes one job.
     *
     * <p>One at a time on purpose. The lease starts at the claim, so claiming ten jobs and running
     * them one after the other lets the later leases run out while they wait, and another worker
     * runs the same job again.
     *
     * @return number of jobs processed
     */
    public int pollOnce() {
        var claimed = executor.claim(instanceId, 1);
        if (claimed.isEmpty()) {
            return 0;
        }

        for (var job : claimed) {
            activeJobs.incrementAndGet();
            try {
                // Execution happens with NO transaction open; see JobExecutor's javadoc.
                var outcome = executor.execute(job, instanceId);
                executor.recordOutcome(job, instanceId, outcome);
            } catch (Exception e) {
                // recordOutcome itself failing (a database blip) must not abort the batch. The job
                // stays RUNNING and the lease reaper will return it to the queue.
                log.error("Failed to record outcome for job {}", job.jobId(), e);
            } finally {
                activeJobs.decrementAndGet();
            }
        }
        return claimed.size();
    }

    /**
     * Stops accepting new work and waits for in-flight jobs.
     *
     * <p>The wait is what makes a rolling deploy safe. Killing a worker mid-job leaves the row
     * RUNNING until its lease expires — the job is not lost, but it is delayed by the lease
     * duration and may then be executed twice. Draining avoids both.
     */
    @PreDestroy
    public void shutdown() {
        log.info("Shutting down worker pool ({} jobs in flight)", activeJobs.get());
        running.set(false);

        if (workers != null) {
            workers.shutdown();
            try {
                if (!workers.awaitTermination(30, TimeUnit.SECONDS)) {
                    log.warn("Workers did not drain within 30s; forcing shutdown. "
                            + "In-flight jobs will be reclaimed when their leases expire.");
                    workers.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                workers.shutdownNow();
            }
        }
    }

    public int activeJobCount() {
        return activeJobs.get();
    }

    public String instanceId() {
        return instanceId;
    }
}
