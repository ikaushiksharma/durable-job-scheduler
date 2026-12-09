package com.portfolio.scheduler.cron;

import com.portfolio.scheduler.config.SchedulerProperties;
import com.portfolio.scheduler.leader.LeaderElector;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Drives cron materialisation on the leader only.
 *
 * <p>Deliberately a separate bean from {@link CronMaterialiser}: {@code materialiseAll()} is
 * {@code @Transactional}, and Spring implements that with a proxy. A {@code @Scheduled} method on
 * the materialiser calling {@code this.materialiseAll()} would bypass the proxy entirely and run
 * with <b>no transaction</b> — while still looking perfectly correct in the source. Splitting the
 * timer from the transactional worker makes the mistake structurally impossible.
 */
@Component
@ConditionalOnProperty(name = "scheduler.cron.enabled", havingValue = "true", matchIfMissing = true)
public class CronScheduleRunner {

    private static final Logger log = LoggerFactory.getLogger(CronScheduleRunner.class);
    private static final String LEASE_NAME = "cron-materialiser";

    private final CronMaterialiser materialiser;
    private final LeaderElector leaderElector;
    private final SchedulerProperties properties;
    private final AtomicBoolean wasLeader = new AtomicBoolean(false);

    public CronScheduleRunner(CronMaterialiser materialiser, LeaderElector leaderElector,
                              SchedulerProperties properties, MeterRegistry meterRegistry) {
        this.materialiser = materialiser;
        this.leaderElector = leaderElector;
        this.properties = properties;

        // A gauge, not a log line: "which instance is the leader?" must be answerable from a
        // dashboard during an incident, not by grepping logs across every pod.
        meterRegistry.gauge("scheduler.cron.is_leader", wasLeader, b -> b.get() ? 1.0 : 0.0);
    }

    @Scheduled(fixedDelayString = "${scheduler.cron.materialise-interval:10s}")
    public void run() {
        try {
            boolean leader = leaderElector.tryAcquire(LEASE_NAME,
                    properties.getCron().getLeaseDuration());

            if (wasLeader.getAndSet(leader) != leader) {
                log.info("Instance {} {} cron leadership",
                        leaderElector.instanceId(), leader ? "ACQUIRED" : "LOST");
            }

            if (!leader) {
                return;
            }

            int created = materialiser.materialiseAll();
            if (created > 0) {
                log.info("Materialised {} cron occurrences", created);
            }

        } catch (Exception e) {
            // Spring's scheduler stops re-running a task that throws. Swallowing keeps cron alive
            // across transient database blips.
            log.error("Cron materialisation failed", e);
        }
    }

    /**
     * Releases leadership on shutdown so a successor takes over immediately rather than waiting out
     * the lease. Turns a lease-length gap in cron coverage into a near-zero one on every deploy.
     */
    @PreDestroy
    public void releaseLeadership() {
        if (wasLeader.get()) {
            leaderElector.release(LEASE_NAME);
        }
    }

    public boolean isLeader() {
        return wasLeader.get();
    }
}
