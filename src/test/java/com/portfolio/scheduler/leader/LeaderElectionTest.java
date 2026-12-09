package com.portfolio.scheduler.leader;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.scheduler.integration.SchedulerTestBase;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Lease-based leader election.
 *
 * <p>Instances are simulated by constructing several {@link LeaderElector}s with distinct ids
 * against the same database — which is precisely what several pods are, from Postgres' point of
 * view.
 */
@SpringBootTest(properties = {
        "scheduler.worker.enabled=false",
        "scheduler.cron.enabled=false"
})
class LeaderElectionTest extends SchedulerTestBase {

    private static final String LEASE = "cron-materialiser";

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private java.time.Clock clock;

    @BeforeEach
    void resetLease() {
        jdbc.update("UPDATE leader_lease SET holder = NULL, acquired_at = NULL, expires_at = NULL "
                + "WHERE lease_name = ?", LEASE);
    }

    private LeaderElector elector(String instanceId) {
        return new LeaderElector(jdbc, clock, instanceId);
    }

    @Test
    @DisplayName("an uncontested instance acquires the lease")
    void acquiresWhenFree() {
        assertThat(elector("instance-1").tryAcquire(LEASE, Duration.ofSeconds(30))).isTrue();
    }

    @Test
    @DisplayName("EXACTLY ONE instance wins — a second cannot take a live lease")
    void onlyOneLeaderAtATime() {
        assertThat(elector("instance-1").tryAcquire(LEASE, Duration.ofSeconds(30))).isTrue();

        assertThat(elector("instance-2").tryAcquire(LEASE, Duration.ofSeconds(30)))
                .as("two leaders would materialise every cron occurrence twice")
                .isFalse();
    }

    @Test
    @DisplayName("the incumbent can RENEW, so leadership does not flap every lease period")
    void incumbentCanRenew() {
        var leader = elector("instance-1");
        assertThat(leader.tryAcquire(LEASE, Duration.ofSeconds(30))).isTrue();

        // Without the `holder = :instanceId` branch in the WHERE clause, the incumbent could not
        // extend its own lease and leadership would bounce between instances continuously.
        assertThat(leader.tryAcquire(LEASE, Duration.ofSeconds(30))).isTrue();
    }

    @Test
    @DisplayName("an EXPIRED lease can be taken over — the failover path")
    void expiredLeaseIsTakenOver() {
        assertThat(elector("dead-instance").tryAcquire(LEASE, Duration.ofSeconds(30))).isTrue();

        // Simulate the holder dying and its lease lapsing.
        jdbc.update("UPDATE leader_lease SET expires_at = now() - interval '1 minute' "
                + "WHERE lease_name = ?", LEASE);

        assertThat(elector("new-instance").tryAcquire(LEASE, Duration.ofSeconds(30)))
                .as("without takeover, one crashed pod would stop cron forever")
                .isTrue();
    }

    @Test
    @DisplayName("release hands over immediately rather than waiting out the lease")
    void releaseAllowsImmediateTakeover() {
        var first = elector("instance-1");
        first.tryAcquire(LEASE, Duration.ofSeconds(30));

        first.release(LEASE);

        assertThat(elector("instance-2").tryAcquire(LEASE, Duration.ofSeconds(30)))
                .as("a graceful shutdown should not leave a 30s hole in cron coverage")
                .isTrue();
    }

    @Test
    @DisplayName("THE race: 20 instances electing simultaneously produce exactly ONE leader")
    void concurrentElectionProducesOneLeader() throws Exception {
        int instances = 20;
        Set<String> winners = ConcurrentHashMap.newKeySet();
        var successes = new AtomicInteger();
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(instances);

        try (ExecutorService pool = Executors.newFixedThreadPool(instances)) {
            for (int i = 0; i < instances; i++) {
                final String instanceId = "instance-" + i;
                pool.submit(() -> {
                    try {
                        startGate.await();
                        if (elector(instanceId).tryAcquire(LEASE, Duration.ofSeconds(30))) {
                            winners.add(instanceId);
                            successes.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(60, TimeUnit.SECONDS)).isTrue();
        }

        // A conditional UPDATE on a single row: Postgres serialises concurrent updates, so exactly
        // one transaction sees a row count of 1. There is no read-then-write race to lose.
        assertThat(successes.get())
                .as("exactly one leader, no matter how many instances start at once")
                .isEqualTo(1);
        assertThat(winners).hasSize(1);
    }

    @Test
    @DisplayName("isHeldBy reports the current holder for dashboards and health checks")
    void reportsHolder() {
        var leader = elector("instance-1");
        leader.tryAcquire(LEASE, Duration.ofSeconds(30));

        assertThat(leader.isHeldBy(LEASE, "instance-1")).isTrue();
        assertThat(leader.isHeldBy(LEASE, "instance-2")).isFalse();
    }

    @Test
    @DisplayName("instance ids include a random suffix so a restarted pod is a NEW identity")
    void instanceIdsAreUnique() {
        // In Kubernetes a restarted pod can reuse a hostname. A new process inheriting the old
        // identity could renew a lease the previous instance held — exactly the takeover the lease
        // exists to prevent.
        var a = new LeaderElector(jdbc, clock, null);
        var b = new LeaderElector(jdbc, clock, null);

        assertThat(a.instanceId()).isNotEqualTo(b.instanceId());
    }
}
