package com.portfolio.scheduler.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

/**
 * A single execution attempt.
 *
 * <p>Kept separate from the job row because the two answer different questions: the job holds
 * <em>current state</em>, this holds <em>what happened</em>. Overwriting {@code last_error} on each
 * retry loses the history, and a job that failed four times for four different reasons is precisely
 * the one you need the history for.
 */
@Entity
@Table(name = "job_attempt")
public class JobAttempt {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @Column(name = "job_id", nullable = false, length = 64)
    private String jobId;

    @Column(name = "attempt", nullable = false)
    private int attempt;

    @Column(name = "worker_id", length = 128)
    private String workerId;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    @Column(name = "outcome", nullable = false, length = 16)
    private String outcome;

    @Column(name = "error", columnDefinition = "text")
    private String error;

    protected JobAttempt() {
    }

    public static JobAttempt of(String jobId, int attempt, String workerId, Instant startedAt,
                                Instant finishedAt, String outcome, String error) {
        var record = new JobAttempt();
        record.jobId = jobId;
        record.attempt = attempt;
        record.workerId = workerId;
        record.startedAt = startedAt;
        record.finishedAt = finishedAt;
        record.outcome = outcome;
        record.error = error == null ? null
                : error.substring(0, Math.min(error.length(), 4000));
        return record;
    }

    public Long getId() {
        return id;
    }

    public String getJobId() {
        return jobId;
    }

    public int getAttempt() {
        return attempt;
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getOutcome() {
        return outcome;
    }

    public String getError() {
        return error;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }
}
