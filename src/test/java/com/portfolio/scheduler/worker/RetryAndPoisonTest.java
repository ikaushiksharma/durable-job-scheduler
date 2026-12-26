package com.portfolio.scheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.scheduler.domain.JobAttempt;
import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.handler.JobContext;
import com.portfolio.scheduler.handler.JobHandler;
import com.portfolio.scheduler.handler.PermanentJobException;
import com.portfolio.scheduler.integration.SchedulerTestBase;
import com.portfolio.scheduler.queue.JobAttemptRepository;
import com.portfolio.scheduler.queue.JobQueue;
import com.portfolio.scheduler.queue.JobRepository;
import java.time.Duration;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Retry, poison-pill isolation, and the transient/permanent distinction.
 *
 * <p>Test handlers are used rather than mocks so failure can be driven deterministically — the
 * unhappy paths are the whole point here, and a handler that fails randomly would make them
 * untestable.
 */
@SpringBootTest(properties = {
        "scheduler.worker.enabled=false",
        "scheduler.cron.enabled=false",
        // Tiny backoff so retries are observable within a test rather than minutes later.
        "scheduler.backoff.base=1ms",
        "scheduler.backoff.max=5ms"
})
class RetryAndPoisonTest extends SchedulerTestBase {

    @Autowired
    private JobQueue queue;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private JobAttemptRepository attempts;

    @Autowired
    private JobExecutor executor;

    @Autowired
    private LeaseReaper reaper;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AlwaysFailsHandler alwaysFails;

    @Autowired
    private FailsThenSucceedsHandler failsTwice;

    @BeforeEach
    void cleanSlate() {
        attempts.deleteAllInBatch();
        jobs.deleteAllInBatch();
        alwaysFails.invocations.set(0);
        failsTwice.invocations.set(0);
    }

    /** Drives one full claim/execute/record cycle, without waiting out the random retry delay. */
    private void runOnce() {
        jdbc.update("UPDATE job SET run_at = now() - interval '1 second' WHERE status = 'PENDING'");
        var claimed = executor.claim("test-worker", 10);
        for (var job : claimed) {
            executor.recordOutcome(job, "test-worker", executor.execute(job, "test-worker"));
        }
    }

    @Test
    @DisplayName("a successful job reaches SUCCEEDED and records its attempt")
    void successIsRecorded() {
        var job = queue.enqueue("test-succeeds", Map.of());

        runOnce();

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(stored.getCompletedAt()).isNotNull();
        assertThat(stored.getLeasedBy()).as("the lease is released on completion").isNull();
        assertThat(attempts.findByJobIdOrderByAttemptAsc(job.getId()))
                .singleElement()
                .satisfies(a -> assertThat(a.getOutcome()).isEqualTo("SUCCEEDED"));
    }

    @Test
    @DisplayName("a transient failure returns the job to PENDING with a future run_at")
    void transientFailureSchedulesRetry() {
        var job = queue.enqueue("test-always-fails", Map.of());

        runOnce();

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(stored.getAttempts()).isEqualTo(1);
        assertThat(stored.getLastError()).contains("boom");
        assertThat(stored.getLeasedBy()).as("the lease is released so another worker may take it").isNull();
    }

    @Test
    @DisplayName("a job that eventually succeeds does so, and the history shows every attempt")
    void retriesUntilSuccess() {
        var job = queue.enqueue("test-fails-twice", Map.of());

        runOnce();   // attempt 1: fails
        runOnce();   // attempt 2: fails
        runOnce();   // attempt 3: succeeds

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(stored.getAttempts()).isEqualTo(3);
        assertThat(failsTwice.invocations.get()).isEqualTo(3);

        // Separate attempt rows, not an overwritten last_error. A job that failed for different
        // reasons each time is exactly the one whose history you need.
        assertThat(attempts.findByJobIdOrderByAttemptAsc(job.getId())).hasSize(3);
    }

    @Test
    @DisplayName("POISON PILL: a job that always fails goes DEAD and stops consuming capacity")
    void exhaustedRetriesGoDead() {
        var job = queue.enqueue("test-always-fails", Map.of(), Duration.ZERO, null, 3, 100);

        for (int i = 0; i < 5; i++) {
            runOnce();
        }

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus())
                .as("without a budget this job would cycle forever, occupying a worker each time")
                .isEqualTo(JobStatus.DEAD);
        assertThat(stored.getAttempts()).isEqualTo(3);
        assertThat(alwaysFails.invocations.get())
                .as("and it must stop being executed once dead")
                .isEqualTo(3);
    }

    @Test
    @DisplayName("a DEAD job is PARKED, not deleted — the payload survives for diagnosis")
    void deadJobsArePreserved() {
        var job = queue.enqueue("test-always-fails", Map.of("orderId", "order-42"),
                Duration.ZERO, null, 1, 100);

        runOnce();

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus()).isEqualTo(JobStatus.DEAD);
        assertThat(stored.getPayload())
                .as("silently dropping exhausted jobs is how a queue quietly loses work")
                .contains("order-42");
        assertThat(stored.getLastError()).isNotBlank();
    }

    @Test
    @DisplayName("a PERMANENT failure skips retries entirely instead of burning the budget")
    void permanentFailureDoesNotRetry() {
        var job = queue.enqueue("test-permanent-failure", Map.of(), Duration.ZERO, null, 10, 100);

        runOnce();

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus())
                .as("retrying a malformed payload or an HTTP 400 cannot help; go straight to DEAD")
                .isEqualTo(JobStatus.DEAD);
        assertThat(stored.getAttempts())
                .as("9 further attempts would waste worker capacity and delay the dead-letter state")
                .isEqualTo(1);
    }

    @Test
    @DisplayName("an unregistered job type fails permanently rather than retrying forever")
    void unknownJobTypeFailsPermanently() {
        var job = queue.enqueue("no-such-handler", Map.of(), Duration.ZERO, null, 10, 100);

        runOnce();

        var stored = jobs.findById(job.getId()).orElseThrow();
        assertThat(stored.getStatus()).isEqualTo(JobStatus.DEAD);
        assertThat(stored.getLastError()).contains("No handler registered");
    }

    @Test
    @DisplayName("a poison job does not block the rest of the queue")
    void poisonJobDoesNotBlockOthers() {
        // Head-of-line blocking is what a naive in-order queue suffers. Here the poison job simply
        // fails and moves aside; healthy jobs behind it still complete.
        queue.enqueue("test-always-fails", Map.of(), Duration.ZERO, null, 1, 1);   // top priority
        var healthy = queue.enqueue("test-succeeds", Map.of(), Duration.ZERO, null, 5, 100);

        runOnce();

        assertThat(jobs.findById(healthy.getId()).orElseThrow().getStatus())
                .as("the healthy job completed despite the poison job going first")
                .isEqualTo(JobStatus.SUCCEEDED);
    }

    @Test
    @DisplayName("an operator can replay a DEAD job once the cause is fixed")
    void deadJobsCanBeReplayed() {
        var job = queue.enqueue("test-always-fails", Map.of(), Duration.ZERO, null, 1, 100);
        runOnce();
        assertThat(jobs.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.DEAD);

        queue.replay(job.getId());

        var replayed = jobs.findById(job.getId()).orElseThrow();
        assertThat(replayed.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(replayed.getAttempts()).as("a fresh budget").isZero();
    }

    @Test
    @DisplayName("a worker that lost its lease cannot overwrite the job's new owner")
    void lateResultFromLostLeaseIsIgnored() {
        var job = queue.enqueue("test-succeeds", Map.of());
        var stale = executor.claim("worker-a", 1).getFirst();
        jdbc.update("UPDATE job SET leased_until = now() - interval '1 minute' WHERE id = ?", job.getId());
        reaper.reap();
        jdbc.update("UPDATE job SET run_at = now() - interval '1 minute' WHERE id = ?", job.getId());
        executor.claim("worker-b", 1);

        executor.recordOutcome(stale, "worker-a", JobExecutor.Outcome.transientFailure("too late"));

        var current = jobs.findById(job.getId()).orElseThrow();
        assertThat(current.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(current.getLeasedBy()).isEqualTo("worker-b");
        assertThat(attempts.findByJobIdOrderByAttemptAsc(job.getId()))
                .extracting(JobAttempt::getOutcome).containsExactly("LEASE_LOST");
    }

    @Test
    @DisplayName("the idempotency key also holds with custom attempts, and when callers race")
    void idempotencyKeyHoldsUnderConcurrency() throws Exception {
        try (var pool = Executors.newFixedThreadPool(8)) {
            var results = pool.invokeAll(Collections.<Callable<String>>nCopies(16, () ->
                    queue.enqueue("test-succeeds", Map.of(), Duration.ZERO, "same-key", 3, 50).getId()));
            var ids = new HashSet<String>();
            for (var result : results) {
                ids.add(result.get());
            }
            assertThat(ids).hasSize(1);
        }
        assertThat(jobs.count()).isEqualTo(1);
    }

    @Test
    @DisplayName("an idempotency key makes a repeated enqueue a no-op")
    void idempotentEnqueue() {
        var first = queue.enqueue("test-succeeds", Map.of(), Duration.ZERO, "order-42-email");
        var second = queue.enqueue("test-succeeds", Map.of(), Duration.ZERO, "order-42-email");

        assertThat(second.getId())
                .as("a client that retries after a timeout must not create a duplicate job")
                .isEqualTo(first.getId());
        assertThat(jobs.count()).isEqualTo(1);
    }

    // ---------- test handlers ----------

    @TestConfiguration
    static class Handlers {

        @Bean
        AlwaysFailsHandler alwaysFailsHandler() {
            return new AlwaysFailsHandler();
        }

        @Bean
        FailsThenSucceedsHandler failsThenSucceedsHandler() {
            return new FailsThenSucceedsHandler();
        }

        @Bean
        JobHandler succeedsHandler() {
            return new JobHandler() {
                @Override
                public String jobType() {
                    return "test-succeeds";
                }

                @Override
                public void handle(JobContext context) {
                    // no-op
                }
            };
        }

        @Bean
        JobHandler permanentFailureHandler() {
            return new JobHandler() {
                @Override
                public String jobType() {
                    return "test-permanent-failure";
                }

                @Override
                public void handle(JobContext context) {
                    throw new PermanentJobException("payload is structurally invalid");
                }
            };
        }
    }

    static class AlwaysFailsHandler implements JobHandler {
        final AtomicInteger invocations = new AtomicInteger();

        @Override
        public String jobType() {
            return "test-always-fails";
        }

        @Override
        public void handle(JobContext context) {
            invocations.incrementAndGet();
            throw new IllegalStateException("boom");
        }
    }

    static class FailsThenSucceedsHandler implements JobHandler {
        final AtomicInteger invocations = new AtomicInteger();

        @Override
        public String jobType() {
            return "test-fails-twice";
        }

        @Override
        public void handle(JobContext context) {
            if (invocations.incrementAndGet() <= 2) {
                throw new IllegalStateException("transient failure " + invocations.get());
            }
        }
    }
}
