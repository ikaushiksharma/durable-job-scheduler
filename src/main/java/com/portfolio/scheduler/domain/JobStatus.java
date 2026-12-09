package com.portfolio.scheduler.domain;

/**
 * Job lifecycle.
 *
 * <pre>
 *   PENDING ──claim──► RUNNING ──success──► SUCCEEDED   (terminal)
 *      ▲                  │
 *      │  retry           ├──failure, attempts &lt; max──► FAILED ──backoff──► PENDING
 *      └──────────────────┤
 *                         ├──failure, attempts = max──► DEAD    (terminal, parked for an operator)
 *                         │
 *                         └──lease expired (worker died)──────► PENDING
 * </pre>
 *
 * <p>The distinction between {@link #FAILED} and {@link #DEAD} is deliberate and load-bearing:
 * FAILED is a transient state on the way back to PENDING, while DEAD means the retry budget is
 * exhausted. A DEAD job is <b>parked, never deleted</b> — the payload is preserved so an operator
 * can inspect it, fix the underlying cause, and replay. Silently dropping exhausted jobs is how a
 * queue quietly loses work.
 */
public enum JobStatus {

    PENDING,
    RUNNING,

    /** Terminal success. */
    SUCCEEDED,

    /** Transient: an attempt failed and a retry is scheduled. */
    FAILED,

    /** Retry budget exhausted. Parked for inspection and manual replay — the dead letter state. */
    DEAD,

    /** Cancelled before it ran. */
    CANCELLED;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == DEAD || this == CANCELLED;
    }
}
