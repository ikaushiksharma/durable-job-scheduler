package com.portfolio.scheduler.cron;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import java.time.Instant;

/** A recurring job definition. */
@Entity
@Table(name = "cron_schedule")
public class CronSchedule {

    @Id
    @Column(name = "id", nullable = false, updatable = false, length = 64)
    private String id;

    @Column(name = "name", nullable = false, unique = true, length = 128)
    private String name;

    @Column(name = "job_type", nullable = false, length = 128)
    private String jobType;

    @Column(name = "cron_expression", nullable = false, length = 128)
    private String cronExpression;

    /**
     * Stored explicitly rather than assuming UTC.
     *
     * <p>"Run at 09:00" almost always means 09:00 *for the business*, and a schedule stored in UTC
     * silently shifts by an hour twice a year in any zone with daylight saving. Keeping the zone
     * makes the intent unambiguous and the DST behaviour correct.
     */
    @Column(name = "timezone", nullable = false, length = 64)
    private String timezone = "UTC";

    /**
     * The job payload, held as a raw JSON string.
     *
     * <p>{@code @JdbcTypeCode(SqlTypes.JSON)} is required, not decorative. Without it Hibernate
     * binds a String parameter as {@code varchar}, and Postgres refuses the implicit cast with
     * <em>"column is of type jsonb but expression is of type character varying"</em>. The annotation
     * makes the driver send it as a JSON-typed parameter instead.
     *
     * <p>Kept as {@code jsonb} rather than {@code text} because it earns its keep operationally: an
     * on-call engineer can query {@code payload->>'customerId'} directly against the dead letter
     * queue, and a GIN index can be added later without a migration of the column type.
     */
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private String payload = "{}";

    @Column(name = "enabled", nullable = false)
    private boolean enabled = true;

    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts = 5;

    @Column(name = "priority", nullable = false)
    private int priority = 100;

    /**
     * Watermark: the last occurrence materialised.
     *
     * <p>Materialisation walks forward from here, which makes catch-up after an outage
     * deterministic. Without a watermark the scheduler would have to guess a starting point, and
     * would either skip missed runs or replay them from an arbitrary past.
     */
    @Column(name = "last_materialised_for")
    private Instant lastMaterialisedFor;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    protected CronSchedule() {
    }

    public static CronSchedule create(String id, String name, String jobType, String cronExpression,
                                      String timezone, String payload, int maxAttempts, int priority) {
        var schedule = new CronSchedule();
        schedule.id = id;
        schedule.name = name;
        schedule.jobType = jobType;
        schedule.cronExpression = cronExpression;
        schedule.timezone = timezone == null ? "UTC" : timezone;
        schedule.payload = payload == null ? "{}" : payload;
        schedule.maxAttempts = maxAttempts;
        schedule.priority = priority;
        schedule.enabled = true;
        return schedule;
    }

    public void advanceWatermark(Instant occurrence) {
        this.lastMaterialisedFor = occurrence;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getJobType() {
        return jobType;
    }

    public String getCronExpression() {
        return cronExpression;
    }

    public String getTimezone() {
        return timezone;
    }

    public String getPayload() {
        return payload;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public int getPriority() {
        return priority;
    }

    public Instant getLastMaterialisedFor() {
        return lastMaterialisedFor;
    }
}
