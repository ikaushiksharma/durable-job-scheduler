package com.portfolio.scheduler.leader;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Lease-based leader election on a single database row.
 *
 * <p>Some work must run on exactly one instance. Cron materialisation is the example here: if every
 * replica materialised the same schedule, each occurrence would be enqueued N times.
 *
 * <p><b>Why not ZooKeeper/etcd/Consul.</b> Those give genuine consensus and are the right answer when
 * leadership must be correct under network partition. They are also another distributed system to
 * run, monitor, and upgrade. When the database is already a hard dependency and a *brief* window of
 * two leaders is tolerable, a database lease is dramatically simpler for equivalent practical safety.
 *
 * <p><b>The safety argument, stated honestly.</b> This is not consensus. A leader whose process
 * freezes (a long GC pause, a hypervisor stall) past its lease expiry can wake up still believing it
 * is the leader while another instance has taken over — the classic split-brain window. The design
 * tolerates that because the work being guarded is <em>idempotent at the storage layer</em>: the
 * unique index on {@code (cron_schedule_id, scheduled_for)} means a second materialisation of the
 * same occurrence simply fails its insert. The lease is an optimisation that stops N-1 instances
 * doing pointless work and contending on that constraint; the constraint is what guarantees
 * correctness. Guarding non-idempotent work this way would be a genuine bug.
 *
 * <p>The election itself is a single conditional {@code UPDATE}. Postgres serialises concurrent
 * updates to the same row, so exactly one instance sees a row count of 1 — there is no
 * read-then-write race to lose.
 */
@Component
public class LeaderElector {

    private static final Logger log = LoggerFactory.getLogger(LeaderElector.class);

    private final JdbcTemplate jdbc;
    private final Clock clock;
    private final String instanceId;

    public LeaderElector(JdbcTemplate jdbc, Clock clock,
                         @org.springframework.beans.factory.annotation.Value("${scheduler.instance-id:}")
                         String configuredId) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.instanceId = (configuredId == null || configuredId.isBlank())
                ? defaultInstanceId()
                : configuredId;
    }

    /**
     * Attempts to acquire or renew the lease.
     *
     * <p>The {@code WHERE} clause admits three cases, and each matters:
     * <ol>
     *   <li>{@code holder IS NULL} — nobody has ever held it
     *   <li>{@code holder = :instanceId} — we already hold it, so this is a renewal (an incumbent
     *       must be able to extend before expiry, or leadership would flap every lease period)
     *   <li>{@code expires_at < now} — the previous holder's lease lapsed, so takeover is permitted
     * </ol>
     *
     * <p>Crucially, a <em>live</em> lease held by someone else matches none of these, so the update
     * affects zero rows and this instance correctly concludes it is not the leader.
     *
     * @return true if this instance holds the lease after the call
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean tryAcquire(String leaseName, Duration leaseDuration) {
        Instant now = clock.instant();
        Instant expiresAt = now.plus(leaseDuration);

        int updated = jdbc.update("""
                UPDATE leader_lease
                   SET holder = ?, acquired_at = ?, expires_at = ?
                 WHERE lease_name = ?
                   AND (holder IS NULL OR holder = ? OR expires_at < ?)
                """,
                instanceId,
                java.sql.Timestamp.from(now),
                java.sql.Timestamp.from(expiresAt),
                leaseName,
                instanceId,
                java.sql.Timestamp.from(now));

        boolean acquired = updated == 1;
        if (acquired) {
            log.debug("Instance {} holds lease '{}' until {}", instanceId, leaseName, expiresAt);
        }
        return acquired;
    }

    /** Releases the lease on graceful shutdown, so a successor takes over immediately. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void release(String leaseName) {
        int updated = jdbc.update("""
                UPDATE leader_lease
                   SET holder = NULL, acquired_at = NULL, expires_at = NULL
                 WHERE lease_name = ? AND holder = ?
                """, leaseName, instanceId);

        if (updated == 1) {
            log.info("Instance {} released lease '{}'", instanceId, leaseName);
        }
    }

    @Transactional(readOnly = true)
    public boolean isHeldBy(String leaseName, String candidate) {
        Integer count = jdbc.queryForObject("""
                SELECT count(*) FROM leader_lease
                 WHERE lease_name = ? AND holder = ? AND expires_at > ?
                """, Integer.class, leaseName, candidate,
                java.sql.Timestamp.from(clock.instant()));
        return count != null && count == 1;
    }

    public String instanceId() {
        return instanceId;
    }

    /**
     * Hostname plus a random suffix.
     *
     * <p>The suffix matters: in Kubernetes a restarted pod can reuse a hostname, and a new process
     * inheriting the old identity would be able to renew a lease the previous instance held — which
     * is precisely the takeover the lease exists to prevent.
     */
    private static String defaultInstanceId() {
        String host;
        try {
            host = java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown";
        }
        return host + '-' + java.util.UUID.randomUUID().toString().substring(0, 8);
    }
}
