package com.portfolio.scheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.integration.SchedulerTestBase;
import com.portfolio.scheduler.queue.JobQueue;
import com.portfolio.scheduler.queue.JobRepository;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Crash recovery.
 *
 * <p>Because execution deliberately happens outside the claiming transaction, a worker killed
 * mid-job cannot clean up after itself — its row stays RUNNING forever. Without a reaper that job is
 * <b>silently lost</b>: the queue looks healthy while work quietly disappears, which is the worst
 * failure mode a job system can have because nothing reports it.
 *
 * <p>A dead worker is simulated by expiring the lease directly in SQL. That is exactly what the
 * database sees after a {@code kill -9}, and it avoids the flakiness of actually killing a thread.
 */
@SpringBootTest(properties = {
        "scheduler.worker.enabled=false",
        "scheduler.cron.enabled=false",
        "scheduler.backoff.base=1ms",
        "scheduler.backoff.max=5ms"
})
class LeaseReaperTest extends SchedulerTestBase {

    @Autowired
    private JobQueue queue;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private JobExecutor executor;

    @Autowired
    private LeaseReaper reaper;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void cleanSlate() {
        jdbc.execute("DELETE FROM job_attempt");
        jobs.deleteAllInBatch();
    }

    /** Simulates a hard worker kill: the row stays RUNNING and its lease lapses. */
    private void expireLease(String jobId) {
        jdbc.update("UPDATE job SET leased_until = now() - interval '1 minute' WHERE id = ?", jobId);
    }

    @Test
    @DisplayName("a job whose lease is still valid is NOT reclaimed")
    void liveLeasesAreNotReclaimed() {
        queue.enqueue("send-email", Map.of("to", "a@b.com"));
        executor.claim("worker-1", 10);

        assertThat(reaper.reap())
                .as("reclaiming a job that is still running would execute it twice concurrently")
                .isZero();
        assertThat(jobs.countByStatus(JobStatus.RUNNING)).isEqualTo(1);
    }

    @Test
    @DisplayName("an expired lease returns the job to PENDING so another worker can take it")
    void expiredLeaseIsReclaimed() {
        var job = queue.enqueue("send-email", Map.of("to", "a@b.com"));
        var claimed = executor.claim("doomed-worker", 10);
        assertThat(claimed).hasSize(1);

        expireLease(job.getId());

        assertThat(reaper.reap()).isEqualTo(1);

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus())
                .as("without this the job is silently lost and nothing reports it")
                .isEqualTo(JobStatus.PENDING);
        assertThat(stored.getLeasedBy()).isNull();
        assertThat(stored.getLastError()).contains("Lease expired");
    }

    @Test
    @DisplayName("a reclaimed job is claimable again and can complete normally")
    void reclaimedJobCompletes() {
        var job = queue.enqueue("send-email", Map.of("to", "a@b.com"));
        executor.claim("doomed-worker", 10);
        expireLease(job.getId());
        reaper.reap();

        var reclaimed = executor.claim("healthy-worker", 10);
        assertThat(reclaimed).hasSize(1);
        executor.recordOutcome(reclaimed.getFirst(), "healthy-worker",
                executor.execute(reclaimed.getFirst(), "healthy-worker"));

        assertThat(jobs.findById(job.getId()).orElseThrow().getStatus())
                .isEqualTo(JobStatus.SUCCEEDED);
    }

    @Test
    @DisplayName("the attempt is NOT refunded, so a crash-inducing job still exhausts its budget")
    void reclaimConsumesTheAttempt() {
        // Otherwise a genuine poison pill -- a payload that OOMs the worker -- would cycle forever,
        // killing a worker on every pass. Counting the attempt at CLAIM time is what makes crashes
        // and exceptions converge on the same dead-letter outcome.
        var job = queue.enqueue("send-email", Map.of("to", "a@b.com"), Duration.ZERO, null, 2, 100);

        executor.claim("worker-1", 10);
        expireLease(job.getId());
        reaper.reap();
        assertThat(jobs.findById(job.getId()).orElseThrow().getAttempts()).isEqualTo(1);

        executor.claim("worker-2", 10);
        expireLease(job.getId());
        reaper.reap();

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getAttempts()).isEqualTo(2);
        assertThat(stored.getStatus())
                .as("a job that reliably kills its worker must eventually be parked")
                .isEqualTo(JobStatus.DEAD);
    }

    @Test
    @DisplayName("the reaper handles a batch of abandoned jobs")
    void reapsMultipleJobs() {
        for (int i = 0; i < 10; i++) {
            queue.enqueue("send-email", Map.of("to", "u" + i + "@x.com"));
        }
        var claimed = executor.claim("doomed-worker", 10);
        claimed.forEach(j -> expireLease(j.jobId()));

        assertThat(reaper.reap()).isEqualTo(10);
        assertThat(jobs.countByStatus(JobStatus.PENDING)).isEqualTo(10);
        assertThat(jobs.countByStatus(JobStatus.RUNNING)).isZero();
    }

    @Test
    @DisplayName("reclaim applies backoff — retrying instantly would just kill the next worker")
    void reclaimAppliesBackoff() {
        var job = queue.enqueue("send-email", Map.of("to", "a@b.com"));
        executor.claim("doomed-worker", 10);
        expireLease(job.getId());

        var before = java.time.Instant.now();
        reaper.reap();

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getRunAt())
                .as("the retry is scheduled, not immediate")
                .isAfterOrEqualTo(before.minusSeconds(1));
    }
}
