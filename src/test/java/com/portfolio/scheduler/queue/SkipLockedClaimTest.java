package com.portfolio.scheduler.queue;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.integration.SchedulerTestBase;
import com.portfolio.scheduler.worker.JobExecutor;
import java.util.Collections;
import java.util.List;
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

/**
 * The load-bearing test of this project.
 *
 * <p>{@code SELECT ... FOR UPDATE SKIP LOCKED} is what makes the queue both correct and scalable, and
 * the two properties fail in different ways:
 *
 * <ul>
 *   <li>Without any lock — two workers claim the same job and the side effect happens twice. In a
 *       job queue that means a customer charged twice or emailed twice.
 *   <li>With {@code FOR UPDATE} but no {@code SKIP LOCKED} — correct, but workers <em>block</em> on
 *       each other's rows, so adding workers adds no throughput. The pool is silently serialised.
 * </ul>
 *
 * <p>These tests assert exact claim counts under real concurrency, which is the only way to
 * distinguish "works" from "appears to work at low load".
 */
@SpringBootTest(properties = {
        // The background pool must be off: it would race these tests for the same rows and make the
        // counts non-deterministic. The tests drive claiming explicitly instead.
        "scheduler.worker.enabled=false",
        "scheduler.cron.enabled=false"
})
class SkipLockedClaimTest extends SchedulerTestBase {

    @Autowired
    private JobQueue queue;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private JobExecutor executor;

    @BeforeEach
    void cleanSlate() {
        jobs.deleteAllInBatch();
    }

    @Test
    @DisplayName("a claimed job is marked RUNNING with a lease")
    void claimMarksRunningAndLeases() {
        queue.enqueue("send-email", java.util.Map.of("to", "a@b.com"));

        var claimed = executor.claim("worker-1", 10);

        assertThat(claimed).hasSize(1);
        var job = jobs.findById(claimed.getFirst().jobId()).orElseThrow();
        assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(job.getLeasedBy()).isEqualTo("worker-1");
        assertThat(job.getLeasedUntil()).isNotNull();
        assertThat(job.getAttempts()).as("the attempt is counted at CLAIM time, not on failure")
                .isEqualTo(1);
    }

    @Test
    @DisplayName("a job scheduled for the future is not claimable yet")
    void futureJobsAreNotClaimed() {
        queue.enqueueIn("send-email", java.util.Map.of("to", "a@b.com"),
                java.time.Duration.ofHours(1));

        assertThat(executor.claim("worker-1", 10))
                .as("run_at is the eligibility clock; delayed jobs must stay invisible")
                .isEmpty();
    }

    @Test
    @DisplayName("THE test: 16 workers claiming 200 jobs concurrently — each job claimed EXACTLY once")
    void concurrentWorkersNeverDoubleClaim() throws Exception {
        int jobCount = 200;
        for (int i = 0; i < jobCount; i++) {
            queue.enqueue("send-email", java.util.Map.of("to", "user" + i + "@example.com"));
        }

        int workerCount = 16;
        // A concurrent SET of claimed ids. A duplicate claim shows up as a failed add, which is the
        // exact failure a broken lock would produce.
        Set<String> claimedIds = ConcurrentHashMap.newKeySet();
        var duplicateClaims = new AtomicInteger();
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(workerCount);

        try (ExecutorService pool = Executors.newFixedThreadPool(workerCount)) {
            for (int w = 0; w < workerCount; w++) {
                final String workerId = "worker-" + w;
                pool.submit(() -> {
                    try {
                        startGate.await();   // release all workers simultaneously -> real contention
                        List<JobExecutor.ClaimedJob> batch;
                        do {
                            batch = executor.claim(workerId, 5);
                            for (var job : batch) {
                                if (!claimedIds.add(job.jobId())) {
                                    duplicateClaims.incrementAndGet();
                                }
                            }
                        } while (!batch.isEmpty());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(120, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(duplicateClaims.get())
                .as("a job claimed twice means the side effect happens twice — charged twice, emailed twice")
                .isZero();
        assertThat(claimedIds)
                .as("and every job was claimed exactly once, so none were lost either")
                .hasSize(jobCount);
        assertThat(jobs.countByStatus(JobStatus.PENDING)).isZero();
        assertThat(jobs.countByStatus(JobStatus.RUNNING)).isEqualTo(jobCount);
    }

    @Test
    @DisplayName("workers make progress in PARALLEL rather than queueing behind each other")
    void workersDoNotBlockEachOther() throws Exception {
        // This is the property SKIP LOCKED adds over plain FOR UPDATE. Without it, worker 2's query
        // BLOCKS on worker 1's locked rows, so concurrency buys nothing at all.
        for (int i = 0; i < 100; i++) {
            queue.enqueue("send-email", java.util.Map.of("to", "u" + i + "@x.com"));
        }

        int workerCount = 8;
        var claimsPerWorker = Collections.synchronizedMap(new java.util.HashMap<String, Integer>());
        var startGate = new CountDownLatch(1);
        var finished = new CountDownLatch(workerCount);

        try (ExecutorService pool = Executors.newFixedThreadPool(workerCount)) {
            for (int w = 0; w < workerCount; w++) {
                final String workerId = "worker-" + w;
                pool.submit(() -> {
                    try {
                        startGate.await();
                        int total = 0;
                        List<JobExecutor.ClaimedJob> batch;
                        do {
                            batch = executor.claim(workerId, 2);
                            total += batch.size();
                        } while (!batch.isEmpty());
                        claimsPerWorker.put(workerId, total);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        finished.countDown();
                    }
                });
            }
            startGate.countDown();
            assertThat(finished.await(120, TimeUnit.SECONDS)).isTrue();
        }

        long workersThatClaimedSomething = claimsPerWorker.values().stream().filter(c -> c > 0).count();

        assertThat(workersThatClaimedSomething)
                .as("work spread across multiple workers — with plain FOR UPDATE they would serialise")
                .isGreaterThan(1);
        assertThat(claimsPerWorker.values().stream().mapToInt(Integer::intValue).sum())
                .as("and nothing was lost or double-counted in the process")
                .isEqualTo(100);
    }

    @Test
    @DisplayName("priority is honoured, with run_at breaking ties so nothing starves")
    void claimsRespectPriorityThenAge() {
        queue.enqueue("send-email", java.util.Map.of("to", "low@x.com"),
                java.time.Duration.ZERO, null, 5, 200);      // low priority (higher number)
        queue.enqueue("send-email", java.util.Map.of("to", "high@x.com"),
                java.time.Duration.ZERO, null, 5, 1);        // high priority

        var claimed = executor.claim("worker-1", 1);

        assertThat(claimed).hasSize(1);
        assertThat(claimed.getFirst().payload())
                .as("lower priority number runs first")
                .contains("high@x.com");
    }

    @Test
    @DisplayName("the batch size bounds how much one worker can take")
    void batchSizeIsRespected() {
        for (int i = 0; i < 50; i++) {
            queue.enqueue("send-email", java.util.Map.of("to", "u" + i + "@x.com"));
        }

        assertThat(executor.claim("worker-1", 7))
                .as("one worker must not monopolise work that idle instances could do")
                .hasSize(7);
    }
}
