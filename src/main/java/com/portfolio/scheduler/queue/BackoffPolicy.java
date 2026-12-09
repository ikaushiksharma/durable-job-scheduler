package com.portfolio.scheduler.queue;

import java.security.SecureRandom;
import java.time.Duration;

/**
 * Exponential backoff with full jitter.
 *
 * <p><b>Why exponential.</b> A fixed retry interval hammers a struggling dependency at a constant
 * rate and prevents it recovering. Exponential growth gives the downstream system geometrically more
 * breathing room with each failure.
 *
 * <p><b>Why jitter is not optional.</b> Without it, 1000 jobs that failed together retry together —
 * forever. The failure synchronises the fleet into a thundering herd that repeatedly re-kills the
 * dependency the instant it recovers, and the pattern never breaks up on its own because every retry
 * keeps them in lockstep.
 *
 * <pre>
 *   no jitter:     ████        ████        ████        ← synchronised spikes
 *   full jitter:   ▁▂▁▃▂▁▂▃▁▂  ▂▁▃▁▂▂▃▁▂▁  ▁▃▂▁▂▁▃▂▁  ← spread across the window
 * </pre>
 *
 * <p><b>Full jitter, specifically.</b> AWS's well-known analysis compares three variants and finds
 * {@code random(0, backoff)} — "full jitter" — gives both the lowest completion time and the fewest
 * total calls. Equal jitter ({@code backoff/2 + random(0, backoff/2)}) is a reasonable second, but
 * full jitter spreads the herd most aggressively, which is what matters when the dependency is
 * already down.
 *
 * <p>The cap matters too: unbounded doubling reaches absurd delays (attempt 20 would be weeks), so a
 * job that will eventually succeed would take longer to retry than anyone would wait.
 */
public final class BackoffPolicy {

    private final Duration baseDelay;
    private final Duration maxDelay;
    private final double multiplier;
    private final SecureRandom random = new SecureRandom();

    public BackoffPolicy(Duration baseDelay, Duration maxDelay, double multiplier) {
        if (baseDelay.isNegative() || baseDelay.isZero()) {
            throw new IllegalArgumentException("baseDelay must be positive");
        }
        if (maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= baseDelay");
        }
        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0");
        }
        this.baseDelay = baseDelay;
        this.maxDelay = maxDelay;
        this.multiplier = multiplier;
    }

    public static BackoffPolicy defaults() {
        return new BackoffPolicy(Duration.ofSeconds(2), Duration.ofMinutes(30), 2.0);
    }

    /**
     * Delay before the given attempt number (1-based).
     *
     * @return a duration in {@code [0, min(base * multiplier^(attempt-1), maxDelay)]}
     */
    public Duration delayFor(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }

        // Computed in double to avoid overflow: base 2s with multiplier 2 exceeds Long.MAX_VALUE
        // millis around attempt 62, and a silent overflow would produce a NEGATIVE delay -- a job
        // retried immediately and forever, which is the exact opposite of backoff.
        double exponentialMillis = baseDelay.toMillis() * Math.pow(multiplier, attempt - 1.0);
        long cappedMillis = (long) Math.min(exponentialMillis, (double) maxDelay.toMillis());

        // Full jitter: uniformly random in [0, cap].
        long jittered = cappedMillis <= 0 ? 0 : random.nextLong(cappedMillis + 1);
        return Duration.ofMillis(jittered);
    }

    /** The un-jittered ceiling for a given attempt. Exposed so tests can assert the bound exactly. */
    public Duration maxDelayFor(int attempt) {
        double exponentialMillis = baseDelay.toMillis() * Math.pow(multiplier, attempt - 1.0);
        return Duration.ofMillis((long) Math.min(exponentialMillis, (double) maxDelay.toMillis()));
    }
}
