package com.portfolio.scheduler.handler;

/**
 * Executes one type of job.
 *
 * <p><b>Handlers must be idempotent.</b> This queue guarantees <em>at-least-once</em> execution, not
 * exactly-once, and that is not a shortcut — it is unavoidable. Consider a worker that completes the
 * side effect and is killed before it can mark the job SUCCEEDED:
 *
 * <pre>
 *   handler.handle(job);        ← the email is sent
 *   [process killed]
 *   markSucceeded(job);         ← never runs
 *   → lease expires → job is reclaimed → the email is sent again
 * </pre>
 *
 * <p>Closing that window would require the side effect and the status update to share a transaction,
 * which is impossible when the side effect is an HTTP call to a payment provider. So the queue is
 * honest about at-least-once and pushes idempotency to the handler, where the domain knowledge to
 * achieve it actually lives — a payment handler can use an idempotency key, an email handler can
 * dedupe on a message id.
 */
public interface JobHandler {

    /** The {@code job_type} this handler serves. Must be unique across handlers. */
    String jobType();

    /**
     * Runs the job.
     *
     * <p>Throwing {@link PermanentJobException} skips retries entirely — see its javadoc for why
     * that distinction matters. Any other exception is treated as transient and retried with backoff.
     *
     * @param context the job's payload and metadata
     */
    void handle(JobContext context) throws Exception;

    /**
     * How long a single attempt may take before the lease is considered lost.
     *
     * <p>Per-handler because job durations differ by orders of magnitude, and a single global
     * timeout is wrong in both directions: too short and a legitimate long job is reclaimed and
     * re-run while it is still working (duplicating its side effects); too long and a genuinely
     * dead worker's jobs sit stuck for hours.
     */
    default java.time.Duration leaseDuration() {
        return java.time.Duration.ofMinutes(5);
    }
}
