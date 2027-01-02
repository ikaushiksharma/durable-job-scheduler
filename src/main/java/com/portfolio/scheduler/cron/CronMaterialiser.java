package com.portfolio.scheduler.cron;

import com.portfolio.scheduler.config.SchedulerProperties;
import com.portfolio.scheduler.queue.JobQueue;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Turns cron schedules into concrete job rows.
 *
 * <p><b>Materialise ahead, do not fire on a timer.</b> The naive design keeps an in-memory timer per
 * schedule and enqueues when it fires. That loses every occurrence during a restart or deploy, and
 * makes "did the 03:00 job run?" unanswerable. Instead, job rows are created <em>in advance</em> with
 * a future {@code run_at}. Workers pick them up when the time arrives, so a scheduler outage shorter
 * than the look-ahead window causes no missed runs at all — the rows already exist.
 *
 * <p><b>Catch-up is bounded.</b> A scheduler down for a week would otherwise materialise every missed
 * minute at once: ten thousand jobs firing simultaneously, which is usually far worse than the missed
 * runs themselves. {@code maxCatchUpOccurrences} caps the burst and logs the skip rather than
 * silently discarding it.
 *
 * <p><b>Duplicate protection is structural.</b> The unique index on
 * {@code (cron_schedule_id, scheduled_for)} means the same occurrence cannot be enqueued twice, even
 * if two instances briefly both believe they are the leader. Leadership reduces contention; the
 * constraint provides the guarantee.
 */
@Component
public class CronMaterialiser {

    private static final Logger log = LoggerFactory.getLogger(CronMaterialiser.class);

    private final CronScheduleRepository schedules;
    private final JobQueue jobQueue;
    private final SchedulerProperties properties;
    private final Clock clock;
    private final Counter materialisedCounter;
    private final Counter skippedCounter;

    public CronMaterialiser(CronScheduleRepository schedules, JobQueue jobQueue,
                            SchedulerProperties properties, Clock clock, MeterRegistry meterRegistry) {
        this.schedules = schedules;
        this.jobQueue = jobQueue;
        this.properties = properties;
        this.clock = clock;
        this.materialisedCounter = Counter.builder("scheduler.cron.materialised").register(meterRegistry);
        this.skippedCounter = Counter.builder("scheduler.cron.skipped")
                .description("Occurrences dropped because catch-up exceeded the cap")
                .register(meterRegistry);
    }

    /**
     * Materialises every due occurrence for every enabled schedule.
     *
     * @return number of job rows created
     */
    @Transactional
    public int materialiseAll() {
        Instant now = clock.instant();
        Instant horizon = now.plus(properties.getCron().getLookAhead());

        int created = 0;
        for (CronSchedule schedule : schedules.findByEnabledTrue()) {
            try {
                created += materialise(schedule, now, horizon);
            } catch (Exception e) {
                // One malformed cron expression must not stop every other schedule.
                log.error("Failed to materialise schedule '{}' ({})",
                        schedule.getName(), schedule.getCronExpression(), e);
            }
        }
        return created;
    }

    private int materialise(CronSchedule schedule, Instant now, Instant horizon) {
        CronExpression expression = CronExpression.parse(schedule.getCronExpression());
        ZoneId zone = ZoneId.of(schedule.getTimezone());

        // Walk forward from the watermark, or from now on the very first run. Starting from `now`
        // for a brand-new schedule is deliberate: materialising its entire history would fire
        // thousands of jobs the moment someone adds a schedule.
        Instant cursor = schedule.getLastMaterialisedFor() != null
                ? schedule.getLastMaterialisedFor()
                : now;

        var occurrences = new ArrayList<Instant>();
        int cap = properties.getCron().getMaxCatchUpOccurrences();

        ZonedDateTime next = ZonedDateTime.ofInstant(cursor, zone);
        while (occurrences.size() < cap) {
            ZonedDateTime candidate = expression.next(next);
            if (candidate == null || candidate.toInstant().isAfter(horizon)) {
                break;
            }
            occurrences.add(candidate.toInstant());
            next = candidate;
        }

        if (occurrences.isEmpty()) {
            return 0;
        }

        Instant watermark = occurrences.getLast();

        // If the cap was hit AND there is still more due, we are behind: say so loudly rather than
        // silently dropping occurrences. A quiet truncation looks identical to "nothing was due".
        // The watermark moves to now, or the next pass would create the runs we just skipped.
        if (occurrences.size() == cap) {
            ZonedDateTime beyond = expression.next(next);
            if (beyond != null && !beyond.toInstant().isAfter(now)) {
                watermark = now;
                skippedCounter.increment();
                log.warn("Schedule '{}' is behind: catch-up capped at {} occurrences, "
                                + "further overdue runs were skipped",
                        schedule.getName(), cap);
            }
        }

        int created = 0;
        for (Instant occurrence : occurrences) {
            boolean inserted = jobQueue.enqueueCronOccurrence(schedule, occurrence);
            if (inserted) {
                created++;
                materialisedCounter.increment();
            }
            // A false return means the unique constraint rejected a duplicate -- which is the
            // expected outcome when two instances race, not an error.
        }

        schedule.advanceWatermark(watermark);
        log.debug("Materialised {} occurrence(s) for schedule '{}'", created, schedule.getName());
        return created;
    }

    /** Occurrences the given schedule would produce next. Powers the preview endpoint. */
    public List<Instant> preview(String cronExpression, String timezone, int count, Instant from) {
        CronExpression expression = CronExpression.parse(cronExpression);
        ZoneId zone = ZoneId.of(timezone == null ? "UTC" : timezone);

        var result = new ArrayList<Instant>();
        ZonedDateTime cursor = ZonedDateTime.ofInstant(from, zone);
        for (int i = 0; i < count; i++) {
            ZonedDateTime next = expression.next(cursor);
            if (next == null) {
                break;
            }
            result.add(next.toInstant());
            cursor = next;
        }
        return result;
    }
}
