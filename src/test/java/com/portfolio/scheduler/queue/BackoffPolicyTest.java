package com.portfolio.scheduler.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.HashSet;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pure unit tests — the backoff maths has no dependencies and deserves none. */
class BackoffPolicyTest {

    private final BackoffPolicy policy =
            new BackoffPolicy(Duration.ofSeconds(2), Duration.ofMinutes(30), 2.0);

    @Test
    @DisplayName("the ceiling grows exponentially: 2s, 4s, 8s, 16s ...")
    void ceilingGrowsExponentially() {
        assertThat(policy.maxDelayFor(1)).isEqualTo(Duration.ofSeconds(2));
        assertThat(policy.maxDelayFor(2)).isEqualTo(Duration.ofSeconds(4));
        assertThat(policy.maxDelayFor(3)).isEqualTo(Duration.ofSeconds(8));
        assertThat(policy.maxDelayFor(4)).isEqualTo(Duration.ofSeconds(16));
    }

    @Test
    @DisplayName("growth is capped, so a retry never lands weeks away")
    void ceilingIsCapped() {
        // Uncapped, attempt 20 would be 2s * 2^19 ≈ 12 days.
        assertThat(policy.maxDelayFor(20)).isEqualTo(Duration.ofMinutes(30));
        assertThat(policy.maxDelayFor(100)).isEqualTo(Duration.ofMinutes(30));
    }

    @Test
    @DisplayName("no overflow at high attempt numbers — a negative delay would retry instantly forever")
    void highAttemptsDoNotOverflow() {
        // base * 2^61 exceeds Long.MAX_VALUE millis. Computing in long would wrap to a NEGATIVE
        // duration, producing a job that retries immediately and forever: the exact opposite of
        // backoff, and a very effective way to melt a downstream service.
        for (int attempt : new int[] {62, 100, 1000, Integer.MAX_VALUE}) {
            assertThat(policy.delayFor(attempt))
                    .as("attempt %d", attempt)
                    .isBetween(Duration.ZERO, Duration.ofMinutes(30));
        }
    }

    @Test
    @DisplayName("jitter keeps every delay within [0, ceiling]")
    void jitterStaysWithinBounds() {
        for (int attempt = 1; attempt <= 10; attempt++) {
            Duration ceiling = policy.maxDelayFor(attempt);
            for (int i = 0; i < 100; i++) {
                assertThat(policy.delayFor(attempt)).isBetween(Duration.ZERO, ceiling);
            }
        }
    }

    @Test
    @DisplayName("THE point of jitter: 1000 jobs failing together do NOT retry together")
    void jitterBreaksUpTheThunderingHerd() {
        // Without jitter every one of these returns the identical delay, so the fleet stays in
        // lockstep and re-kills the dependency the instant it recovers — forever.
        var distinctDelays = new HashSet<Long>();
        for (int i = 0; i < 1000; i++) {
            distinctDelays.add(policy.delayFor(5).toMillis());
        }

        assertThat(distinctDelays)
                .as("full jitter must spread retries across the window, not synchronise them")
                .hasSizeGreaterThan(500);
    }

    @Test
    @DisplayName("delays spread across the whole window rather than clustering")
    void jitterIsUniform() {
        Duration ceiling = policy.maxDelayFor(6);   // 64s
        long half = ceiling.toMillis() / 2;

        long belowHalf = IntStream.range(0, 1000)
                .filter(i -> policy.delayFor(6).toMillis() < half)
                .count();

        // Full jitter is uniform in [0, ceiling], so roughly half should fall below the midpoint.
        // A wide band keeps this from flaking while still catching a genuinely broken distribution.
        assertThat(belowHalf).isBetween(400L, 600L);
    }

    @Test
    @DisplayName("invalid configuration is rejected at construction, not at retry time")
    void invalidConfigurationIsRejected() {
        assertThatThrownBy(() -> new BackoffPolicy(Duration.ZERO, Duration.ofMinutes(1), 2.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BackoffPolicy(Duration.ofMinutes(5), Duration.ofSeconds(1), 2.0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxDelay");
        assertThatThrownBy(() -> new BackoffPolicy(Duration.ofSeconds(1), Duration.ofMinutes(1), 0.5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("multiplier");
        assertThatThrownBy(() -> policy.delayFor(0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
