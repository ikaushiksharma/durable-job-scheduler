package com.portfolio.scheduler.queue;

import com.portfolio.scheduler.domain.Job;
import com.portfolio.scheduler.domain.JobStatus;
import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface JobRepository extends JpaRepository<Job, String> {

    /**
     * Claims a batch of eligible jobs for one worker.
     *
     * <p><b>{@code FOR UPDATE SKIP LOCKED} is the entire design.</b> Consider the three alternatives:
     *
     * <ul>
     *   <li><b>Plain {@code SELECT} then {@code UPDATE}</b> — two workers read the same row and both
     *       run the job. A classic lost update, and in a job queue it means the customer gets two
     *       emails or is charged twice.
     *   <li><b>{@code SELECT ... FOR UPDATE}</b> (no {@code SKIP LOCKED}) — correct, but the second
     *       worker <em>blocks</em> waiting for the first worker's locked rows. Adding workers adds no
     *       throughput at all; they simply queue behind each other. The pool is serialised.
     *   <li><b>{@code SELECT ... FOR UPDATE SKIP LOCKED}</b> — the second worker steps over locked
     *       rows and immediately claims different ones. Correct <em>and</em> linearly scalable.
     * </ul>
     *
     * <p>This is implemented as a native query rather than through JPA because Hibernate's
     * {@code @Lock(PESSIMISTIC_WRITE)} plus a lock-timeout hint is an indirect way of expressing it,
     * and the exact SQL matters enough here to be written out and read.
     *
     * <p>Ordering by {@code (priority, run_at, id)} matches the partial index exactly, so the claim
     * is an index scan of the pending set rather than a sort. Including {@code id} makes the order
     * total, which keeps the scan deterministic under concurrency.
     */
    @Query(value = """
                   SELECT * FROM job
                    WHERE status = 'PENDING'
                      AND run_at <= :now
                    ORDER BY priority ASC, run_at ASC, id ASC
                    LIMIT :batchSize
                      FOR UPDATE SKIP LOCKED
                   """, nativeQuery = true)
    List<Job> claimBatch(@Param("now") Instant now, @Param("batchSize") int batchSize);

    /**
     * Finds jobs abandoned by a dead worker.
     *
     * <p>{@code SKIP LOCKED} here too: several instances may run the reaper concurrently, and they
     * must not fight over the same abandoned rows.
     */
    @Query(value = """
                   SELECT * FROM job
                    WHERE status = 'RUNNING'
                      AND leased_until < :now
                    ORDER BY leased_until ASC
                    LIMIT :batchSize
                      FOR UPDATE SKIP LOCKED
                   """, nativeQuery = true)
    List<Job> claimExpiredLeases(@Param("now") Instant now, @Param("batchSize") int batchSize);

    /** Locks the row, so a worker's outcome and the lease reaper cannot overwrite each other. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select j from Job j where j.id = :id")
    Optional<Job> findByIdForUpdate(@Param("id") String id);

    Optional<Job> findByIdempotencyKey(String idempotencyKey);

    List<Job> findByStatusOrderByRunAtAsc(JobStatus status, org.springframework.data.domain.Limit limit);

    long countByStatus(JobStatus status);

    long countByJobTypeAndStatus(String jobType, JobStatus status);

    /**
     * Queue depth by age — the single most useful operational metric.
     *
     * <p>A rising count of jobs whose {@code run_at} is well in the past means workers are not
     * keeping up. Total queue size does not show this, because it includes jobs legitimately
     * scheduled for the future.
     */
    @Query(value = """
                   SELECT coalesce(EXTRACT(EPOCH FROM (now() - MIN(run_at))), 0)
                     FROM job
                    WHERE status = 'PENDING' AND run_at <= now()
                   """, nativeQuery = true)
    double oldestPendingAgeSeconds();

    /**
     * Housekeeping. Without it the table grows without bound; the partial index keeps the claim fast
     * regardless, but the table itself still consumes storage and slows backups and vacuums.
     */
    @Modifying
    @Query("delete from Job j where j.status = :status and j.completedAt < :cutoff")
    int deleteCompletedBefore(@Param("status") JobStatus status, @Param("cutoff") Instant cutoff);
}
