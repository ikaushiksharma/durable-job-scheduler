package com.portfolio.scheduler.api;

import com.portfolio.scheduler.cron.CronMaterialiser;
import com.portfolio.scheduler.cron.CronSchedule;
import com.portfolio.scheduler.cron.CronScheduleRepository;
import com.portfolio.scheduler.cron.CronScheduleRunner;
import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.queue.JobQueue;
import com.portfolio.scheduler.queue.JobRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Operational surface: queue health, the dead letter queue, and cron administration. */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final JobRepository jobs;
    private final JobQueue queue;
    private final CronScheduleRepository schedules;
    private final CronMaterialiser materialiser;
    /**
     * Optional: the cron runner is {@code @ConditionalOnProperty} and absent when cron is disabled
     * (a worker-only deployment, or a test that drives materialisation itself). An ObjectProvider
     * keeps this controller usable in those configurations instead of failing the whole context —
     * a hard dependency on a conditional bean makes the condition unusable in practice.
     */
    private final org.springframework.beans.factory.ObjectProvider<CronScheduleRunner> cronRunner;
    private final Clock clock;

    public AdminController(JobRepository jobs, JobQueue queue, CronScheduleRepository schedules,
                           CronMaterialiser materialiser,
                           org.springframework.beans.factory.ObjectProvider<CronScheduleRunner> cronRunner,
                           Clock clock) {
        this.jobs = jobs;
        this.queue = queue;
        this.schedules = schedules;
        this.materialiser = materialiser;
        this.cronRunner = cronRunner;
        this.clock = clock;
    }

    /**
     * Queue health.
     *
     * <p>{@code oldestPendingAgeSeconds} is the metric that matters most: total queue size includes
     * jobs legitimately scheduled for the future, so it stays flat even while the workers fall
     * hopelessly behind. The age of the oldest *overdue* job does not.
     */
    @GetMapping("/queue")
    public Map<String, Object> queueStats() {
        return Map.of(
                "pending", jobs.countByStatus(JobStatus.PENDING),
                "running", jobs.countByStatus(JobStatus.RUNNING),
                "succeeded", jobs.countByStatus(JobStatus.SUCCEEDED),
                "dead", jobs.countByStatus(JobStatus.DEAD),
                "cancelled", jobs.countByStatus(JobStatus.CANCELLED),
                "oldestPendingAgeSeconds", jobs.oldestPendingAgeSeconds(),
                "isCronLeader", cronRunner.getIfAvailable() != null && cronRunner.getObject().isLeader());
    }

    /** The dead letter queue, with the error that parked each job. */
    @GetMapping("/dead")
    public List<Map<String, Object>> deadLetters(@RequestParam(defaultValue = "50") int limit) {
        return jobs.findByStatusOrderByRunAtAsc(JobStatus.DEAD, Limit.of(limit)).stream()
                .map(job -> Map.<String, Object>of(
                        "id", job.getId(),
                        "jobType", job.getJobType(),
                        "attempts", job.getAttempts(),
                        "lastError", job.getLastError() == null ? "" : job.getLastError(),
                        "payload", job.getPayload()))
                .toList();
    }

    /**
     * Bulk replay of the dead letter queue.
     *
     * <p>A DLQ that cannot be replayed is just a slower way of dropping work. This is the endpoint
     * an operator uses after fixing the underlying cause.
     */
    @PostMapping("/dead/replay")
    public Map<String, Object> replayDead(@RequestParam(defaultValue = "100") int limit) {
        return Map.of("replayed", queue.replayDead(limit));
    }

    @GetMapping("/cron")
    public List<Map<String, Object>> listSchedules() {
        return schedules.findAll().stream()
                .map(s -> Map.<String, Object>of(
                        "id", s.getId(),
                        "name", s.getName(),
                        "jobType", s.getJobType(),
                        "cron", s.getCronExpression(),
                        "timezone", s.getTimezone(),
                        "enabled", s.isEnabled(),
                        "lastMaterialisedFor",
                        s.getLastMaterialisedFor() == null ? "" : s.getLastMaterialisedFor().toString()))
                .toList();
    }

    @PostMapping("/cron")
    public Map<String, Object> createSchedule(@Valid @RequestBody CronRequest request) {
        requireValidCron(request.cronExpression(), request.timezone());
        var schedule = schedules.save(CronSchedule.create(
                UUID.randomUUID().toString(), request.name(), request.jobType(),
                request.cronExpression(), request.timezone(), request.payload(),
                request.maxAttempts() == null ? 5 : request.maxAttempts(),
                request.priority() == null ? 100 : request.priority()));

        return Map.of("id", schedule.getId(), "name", schedule.getName());
    }

    /**
     * Previews upcoming occurrences without creating anything.
     *
     * <p>Cron expressions are notoriously easy to get wrong — {@code 0 0 * * *} and {@code 0 * * * *}
     * differ by a factor of 24. Being able to check before saving turns a production incident into a
     * five-second sanity check.
     */
    @GetMapping("/cron/preview")
    public List<String> preview(@RequestParam String cronExpression,
                                @RequestParam(defaultValue = "UTC") String timezone,
                                @RequestParam(defaultValue = "5") int count) {
        requireValidCron(cronExpression, timezone);
        return materialiser.preview(cronExpression, timezone, count, clock.instant()).stream()
                .map(Instant::toString)
                .toList();
    }

    /** A schedule that cannot be parsed would be saved, then fail on every pass and never run. */
    private static void requireValidCron(String cronExpression, String timezone) {
        try {
            CronExpression.parse(cronExpression);
            if (timezone != null) {
                ZoneId.of(timezone);
            }
        } catch (IllegalArgumentException | DateTimeException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage(), e);
        }
    }

    public record CronRequest(@NotBlank String name, @NotBlank String jobType,
                              @NotBlank String cronExpression, String timezone,
                              String payload, Integer maxAttempts, Integer priority) {
    }
}
