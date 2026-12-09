package com.portfolio.scheduler.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.handler.JobContext;
import com.portfolio.scheduler.handler.JobHandler;
import com.portfolio.scheduler.queue.JobQueue;
import com.portfolio.scheduler.queue.JobRepository;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;

/**
 * The full system with the real worker pool running: enqueue over HTTP, watch it execute.
 *
 * <p>Everything else in this suite drives the executor manually for determinism. This one lets the
 * background threads do the work, which is the only way to prove the poll loop, the thread pool, and
 * the transaction boundaries actually compose.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "scheduler.worker.enabled=true",
                "scheduler.worker.concurrency=4",
                "scheduler.worker.idle-poll-interval=50ms",
                "scheduler.cron.enabled=false",
                "scheduler.backoff.base=10ms",
                "scheduler.backoff.max=100ms"
        })
// The worker pool is a live background thread pool touching the shared database. Spring caches test
// contexts across classes, so without this it would keep polling during OTHER test classes and
// corrupt their assertions.
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class SchedulerEndToEndTest extends SchedulerTestBase {

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JobQueue queue;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private CountingHandler counting;

    @LocalServerPort
    private int port;

    @BeforeEach
    void cleanSlate() {
        jdbc.execute("DELETE FROM job_attempt");
        jobs.deleteAllInBatch();
        counting.executions.set(0);
        counting.seenJobIds.clear();
    }

    private String url(String path) {
        return "http://localhost:" + port + path;
    }

    @Test
    @DisplayName("a job enqueued over HTTP is picked up and executed by the worker pool")
    void enqueuedJobIsExecuted() {
        var response = rest.postForEntity(url("/api/jobs"),
                Map.of("jobType", "e2e-counting", "payload", Map.of("n", 1)), Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        String jobId = (String) response.getBody().get("id");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(jobs.findById(jobId).orElseThrow().getStatus())
                        .isEqualTo(JobStatus.SUCCEEDED));
    }

    @Test
    @DisplayName("100 jobs are all executed EXACTLY once by the concurrent worker pool")
    void concurrentWorkersExecuteEachJobOnce() {
        for (int i = 0; i < 100; i++) {
            queue.enqueue("e2e-counting", Map.of("n", i));
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(jobs.countByStatus(JobStatus.SUCCEEDED)).isEqualTo(100));

        assertThat(counting.executions.get())
                .as("4 workers, 100 jobs — no job executed twice, none skipped")
                .isEqualTo(100);
        assertThat(counting.seenJobIds).hasSize(100);
    }

    @Test
    @DisplayName("a delayed job does not run before its time")
    void delayedJobWaits() {
        var job = queue.enqueueIn("e2e-counting", Map.of("n", 1), Duration.ofSeconds(30));

        // Give the pool ample opportunity to pick it up early.
        await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(jobs.findById(job.getId()).orElseThrow().getStatus())
                        .as("run_at is a hard eligibility gate, not a hint")
                        .isEqualTo(JobStatus.PENDING));
    }

    @Test
    @DisplayName("a failing job retries automatically and ends up DEAD, visible in the DLQ")
    void failingJobEndsInDeadLetterQueue() {
        var job = queue.enqueue("e2e-always-fails", Map.of(), Duration.ZERO, null, 2, 100);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(jobs.findById(job.getId()).orElseThrow().getStatus())
                        .isEqualTo(JobStatus.DEAD));

        var dlq = rest.getForEntity(url("/admin/dead"), java.util.List.class);
        assertThat(dlq.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(dlq.getBody())
                .as("a DLQ nobody can inspect is just a slower way of dropping work")
                .isNotEmpty();
    }

    @Test
    @DisplayName("an operator can replay the DLQ once the cause is fixed")
    void deadLetterQueueCanBeReplayed() {
        queue.enqueue("e2e-always-fails", Map.of(), Duration.ZERO, null, 1, 100);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(jobs.countByStatus(JobStatus.DEAD)).isEqualTo(1));

        var response = rest.postForEntity(url("/admin/dead/replay"), null, Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) response.getBody().get("replayed")).intValue()).isEqualTo(1);
    }

    @Test
    @DisplayName("the attempt history is exposed for debugging")
    void attemptHistoryIsQueryable() {
        var job = queue.enqueue("e2e-always-fails", Map.of(), Duration.ZERO, null, 2, 100);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(jobs.findById(job.getId()).orElseThrow().getStatus())
                        .isEqualTo(JobStatus.DEAD));

        var history = rest.getForEntity(url("/api/jobs/" + job.getId() + "/attempts"),
                java.util.List.class);

        assertThat(history.getBody())
                .as("a job that failed for different reasons each time needs its full history")
                .hasSize(2);
    }

    @Test
    @DisplayName("queue stats expose the oldest overdue job — the metric that actually matters")
    void queueStatsAreExposed() {
        var stats = rest.getForEntity(url("/admin/queue"), Map.class);

        assertThat(stats.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(stats.getBody())
                .containsKeys("pending", "running", "succeeded", "dead", "oldestPendingAgeSeconds");
    }

    @TestConfiguration
    static class Handlers {

        @Bean
        CountingHandler countingHandler() {
            return new CountingHandler();
        }

        @Bean
        JobHandler e2eAlwaysFailsHandler() {
            return new JobHandler() {
                @Override
                public String jobType() {
                    return "e2e-always-fails";
                }

                @Override
                public Duration leaseDuration() {
                    return Duration.ofSeconds(10);
                }

                @Override
                public void handle(JobContext context) {
                    throw new IllegalStateException("always fails");
                }
            };
        }
    }

    static class CountingHandler implements JobHandler {
        final AtomicInteger executions = new AtomicInteger();
        final Set<String> seenJobIds = ConcurrentHashMap.newKeySet();

        @Override
        public String jobType() {
            return "e2e-counting";
        }

        @Override
        public Duration leaseDuration() {
            return Duration.ofSeconds(30);
        }

        @Override
        public void handle(JobContext context) {
            executions.incrementAndGet();
            seenJobIds.add(context.jobId());
        }
    }
}
