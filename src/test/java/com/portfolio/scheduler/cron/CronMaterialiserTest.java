package com.portfolio.scheduler.cron;

import static org.assertj.core.api.Assertions.assertThat;

import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.integration.SchedulerTestBase;
import com.portfolio.scheduler.queue.JobQueue;
import com.portfolio.scheduler.queue.JobRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Cron materialisation.
 *
 * <p>The design being verified: occurrences become real job rows <em>ahead of time</em>, rather than
 * firing from an in-memory timer. That is what makes a scheduler restart harmless and makes "did the
 * 03:00 job run?" an answerable question.
 */
@SpringBootTest(properties = {
        "scheduler.worker.enabled=false",
        // The runner is disabled so tests drive materialisation explicitly; a background leader
        // would race every assertion.
        "scheduler.cron.enabled=false",
        "scheduler.cron.look-ahead=10m",
        "scheduler.cron.max-catch-up-occurrences=5"
})
class CronMaterialiserTest extends SchedulerTestBase {

    @Autowired
    private JobQueue queue;

    @Autowired
    private CronMaterialiser materialiser;

    @Autowired
    private CronScheduleRepository schedules;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void cleanSlate() {
        jdbc.execute("DELETE FROM job_attempt");
        jobs.deleteAllInBatch();
        schedules.deleteAllInBatch();
    }

    private CronSchedule schedule(String name, String cron) {
        return schedules.save(CronSchedule.create(UUID.randomUUID().toString(), name,
                "send-email", cron, "UTC", "{\"to\":\"cron@example.com\"}", 3, 50));
    }

    @Test
    @DisplayName("occurrences are materialised as real job rows, ahead of time")
    void materialisesUpcomingOccurrences() {
        schedule("every-minute", "0 * * * * *");   // every minute, on the second

        int created = materialiser.materialiseAll();

        assertThat(created).isPositive();
        assertThat(jobs.countByStatus(JobStatus.PENDING)).isEqualTo(created);
    }

    @Test
    @DisplayName("materialised jobs carry a FUTURE run_at, so workers pick them up at the right time")
    void materialisedJobsAreScheduledNotImmediate() {
        schedule("every-minute", "0 * * * * *");
        materialiser.materialiseAll();

        var job = jobs.findAll().getFirst();

        assertThat(job.getRunAt())
                .as("creating them ahead is what makes a scheduler restart harmless")
                .isAfter(Instant.now().minusSeconds(60));
        assertThat(job.getScheduledFor())
                .as("the occurrence identity is stored separately from run_at")
                .isNotNull();
        assertThat(job.getCronScheduleId()).isNotNull();
    }

    @Test
    @DisplayName("repeated materialisation never produces a DUPLICATE occurrence")
    void materialisationNeverDuplicates() {
        schedule("every-minute", "0 * * * * *");

        // Several passes. Each may legitimately create the NEXT batch — the catch-up cap means one
        // pass does not necessarily fill the whole look-ahead window, and progressing is correct.
        // What must never happen is the same occurrence being created twice.
        materialiser.materialiseAll();
        materialiser.materialiseAll();
        materialiser.materialiseAll();

        Long total = jdbc.queryForObject("SELECT count(*) FROM job", Long.class);
        Long distinctOccurrences = jdbc.queryForObject(
                "SELECT count(DISTINCT (cron_schedule_id, scheduled_for)) FROM job", Long.class);

        assertThat(total).isPositive();
        assertThat(distinctOccurrences)
                .as("every job row corresponds to a distinct occurrence — no duplicate runs")
                .isEqualTo(total);
    }

    @Test
    @DisplayName("the watermark prevents re-materialising occurrences already created")
    void watermarkPreventsRework() {
        schedule("hourly", "0 0 * * * *");

        materialiser.materialiseAll();
        long afterFirst = jobs.count();

        // Hourly with a 10m look-ahead: at most one occurrence fits the window, so the watermark
        // has already reached the horizon and a second pass has genuinely nothing to do.
        int second = materialiser.materialiseAll();

        assertThat(second).isZero();
        assertThat(jobs.count()).isEqualTo(afterFirst);
    }

    @Test
    @DisplayName("the unique index blocks duplicates even if two leaders race")
    void duplicateOccurrencesAreRejectedByTheDatabase() {
        var schedule = schedule("every-minute", "0 * * * * *");
        materialiser.materialiseAll();

        var existing = jobs.findAll().getFirst();
        long before = jobs.count();

        // Simulate a split-brain window: a second "leader" tries to materialise the SAME occurrence.
        // Leadership reduces contention; this constraint is what actually guarantees correctness.
        Long duplicates = jdbc.queryForObject("""
                SELECT count(*) FROM job
                 WHERE cron_schedule_id = ? AND scheduled_for = ?
                """, Long.class, schedule.getId(),
                java.sql.Timestamp.from(existing.getScheduledFor()));

        assertThat(duplicates).isEqualTo(1L);
        assertThat(jobs.count()).isEqualTo(before);

        assertThat(queue.enqueueCronOccurrence(schedule, existing.getScheduledFor()))
                .as("the losing leader gets a clean 'already exists', not an exception")
                .isFalse();
        assertThat(jobs.count()).isEqualTo(before);
    }

    @Test
    @DisplayName("catch-up after an outage is CAPPED so a week of downtime is not a thundering herd")
    void catchUpIsBounded() {
        var schedule = schedule("every-minute", "0 * * * * *");

        // Pretend the scheduler has been down for a day: the watermark is far in the past.
        jdbc.update("UPDATE cron_schedule SET last_materialised_for = now() - interval '1 day' "
                + "WHERE id = ?", schedule.getId());

        int created = materialiser.materialiseAll();

        assertThat(created)
                .as("1440 missed minutes must NOT all fire at once — that is usually worse than "
                        + "the missed runs themselves")
                .isLessThanOrEqualTo(5);
    }

    @Test
    @DisplayName("the watermark advances, making catch-up deterministic")
    void watermarkAdvances() {
        var schedule = schedule("every-minute", "0 * * * * *");
        assertThat(schedule.getLastMaterialisedFor()).isNull();

        materialiser.materialiseAll();

        assertThat(schedules.findById(schedule.getId()).orElseThrow().getLastMaterialisedFor())
                .as("without a watermark the scheduler would have to guess where to resume")
                .isNotNull();
    }

    @Test
    @DisplayName("a brand-new schedule does not backfill its entire history")
    void newScheduleStartsFromNow() {
        schedule("hourly", "0 0 * * * *");
        materialiser.materialiseAll();

        assertThat(jobs.findAll())
                .as("materialising a new schedule's history would fire thousands of jobs instantly")
                .allSatisfy(job -> assertThat(job.getScheduledFor())
                        .isAfter(Instant.now().minus(Duration.ofMinutes(1))));
    }

    @Test
    @DisplayName("disabled schedules are skipped")
    void disabledSchedulesAreSkipped() {
        var schedule = schedule("disabled-one", "0 * * * * *");
        schedule.setEnabled(false);
        schedules.save(schedule);

        assertThat(materialiser.materialiseAll()).isZero();
        assertThat(jobs.count()).isZero();
    }

    @Test
    @DisplayName("one broken cron expression does not stop the other schedules")
    void malformedExpressionDoesNotBlockOthers() {
        schedules.save(CronSchedule.create(UUID.randomUUID().toString(), "broken",
                "send-email", "not a cron expression", "UTC", "{}", 3, 50));
        schedule("healthy", "0 * * * * *");

        int created = materialiser.materialiseAll();

        assertThat(created)
                .as("a single bad schedule must not take down every other schedule")
                .isPositive();
    }

    @Test
    @DisplayName("preview shows upcoming occurrences without creating anything")
    void previewCreatesNothing() {
        var upcoming = materialiser.preview("0 0 * * * *", "UTC", 3, Instant.now());

        assertThat(upcoming).hasSize(3);
        assertThat(upcoming.get(1)).isAfter(upcoming.get(0));
        assertThat(jobs.count())
                .as("cron expressions are easy to get wrong; previewing must be side-effect free")
                .isZero();
    }

    @Test
    @DisplayName("the timezone is honoured, so DST does not silently shift a schedule")
    void timezoneIsRespected() {
        // "Run at 09:00" almost always means 09:00 for the BUSINESS. A schedule stored in UTC drifts
        // by an hour twice a year in any zone with daylight saving.
        var utc = materialiser.preview("0 0 9 * * *", "UTC", 1, Instant.now());
        var tokyo = materialiser.preview("0 0 9 * * *", "Asia/Tokyo", 1, Instant.now());

        assertThat(utc.getFirst())
                .as("09:00 UTC and 09:00 in Tokyo are different instants")
                .isNotEqualTo(tokyo.getFirst());
    }

    @Test
    @DisplayName("overdue runs past the catch-up cap are skipped for good, not created by the next pass")
    void skippedRunsStaySkipped() {
        var overdue = schedule("every-minute", "0 * * * * *");
        overdue.advanceWatermark(Instant.now().minus(Duration.ofHours(1)));
        schedules.save(overdue);

        materialiser.materialiseAll();
        materialiser.materialiseAll();

        Long late = jdbc.queryForObject(
                "SELECT count(*) FROM job WHERE scheduled_for < now() - interval '1 minute'", Long.class);
        assertThat(late).as("an hour was missed, and the cap is 5").isEqualTo(5);
        assertThat(jobs.count()).as("and upcoming runs are created again").isGreaterThan(5);
    }
}
