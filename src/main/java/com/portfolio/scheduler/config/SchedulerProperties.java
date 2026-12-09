package com.portfolio.scheduler.config;

import jakarta.validation.constraints.Min;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "scheduler")
public class SchedulerProperties {

    private Worker worker = new Worker();
    private Backoff backoff = new Backoff();
    private Cron cron = new Cron();

    public Worker getWorker() {
        return worker;
    }

    public void setWorker(Worker worker) {
        this.worker = worker;
    }

    public Backoff getBackoff() {
        return backoff;
    }

    public void setBackoff(Backoff backoff) {
        this.backoff = backoff;
    }

    public Cron getCron() {
        return cron;
    }

    public void setCron(Cron cron) {
        this.cron = cron;
    }

    public static class Worker {
        private boolean enabled = true;

        /** Concurrent job threads on this instance. */
        @Min(1)
        private int concurrency = 4;

        /**
         * Jobs claimed per poll.
         *
         * <p>Larger batches amortise the claim query, but a batch is claimed atomically and held by
         * one worker — so an oversized batch lets one instance monopolise work that idle instances
         * could be doing. Keeping it near the concurrency level balances the two.
         */
        @Min(1)
        private int batchSize = 10;

        /**
         * Delay between polls when the queue was empty.
         *
         * <p>Only applied when nothing was found; after a non-empty poll the worker loops
         * immediately. That gives low latency under load without polling a quiet database 20 times a
         * second for nothing.
         */
        private Duration idlePollInterval = Duration.ofMillis(500);

        /** Fallback when a handler does not declare its own. */
        private Duration defaultLeaseDuration = Duration.ofMinutes(5);

        /** How often to look for jobs abandoned by dead workers. */
        private Duration reaperInterval = Duration.ofSeconds(30);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public Duration getIdlePollInterval() {
            return idlePollInterval;
        }

        public void setIdlePollInterval(Duration idlePollInterval) {
            this.idlePollInterval = idlePollInterval;
        }

        public Duration getDefaultLeaseDuration() {
            return defaultLeaseDuration;
        }

        public void setDefaultLeaseDuration(Duration defaultLeaseDuration) {
            this.defaultLeaseDuration = defaultLeaseDuration;
        }

        public Duration getReaperInterval() {
            return reaperInterval;
        }

        public void setReaperInterval(Duration reaperInterval) {
            this.reaperInterval = reaperInterval;
        }
    }

    public static class Backoff {
        private Duration base = Duration.ofSeconds(2);
        private Duration max = Duration.ofMinutes(30);
        private double multiplier = 2.0;

        public Duration getBase() {
            return base;
        }

        public void setBase(Duration base) {
            this.base = base;
        }

        public Duration getMax() {
            return max;
        }

        public void setMax(Duration max) {
            this.max = max;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }
    }

    public static class Cron {
        private boolean enabled = true;

        /** How often the leader materialises due occurrences. */
        private Duration materialiseInterval = Duration.ofSeconds(10);

        /**
         * How far ahead to create job rows.
         *
         * <p>Materialising in advance means a brief scheduler outage does not cause a missed run —
         * the job row already exists and workers pick it up when its {@code run_at} arrives.
         */
        private Duration lookAhead = Duration.ofMinutes(5);

        /**
         * Cap on catch-up after an outage.
         *
         * <p>Without it, a scheduler down for a week would materialise every missed minute at once —
         * ten thousand jobs firing simultaneously, which is usually far worse than the missed runs.
         */
        @Min(1)
        private int maxCatchUpOccurrences = 10;

        /** Lease duration for leadership. */
        private Duration leaseDuration = Duration.ofSeconds(30);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getMaterialiseInterval() {
            return materialiseInterval;
        }

        public void setMaterialiseInterval(Duration materialiseInterval) {
            this.materialiseInterval = materialiseInterval;
        }

        public Duration getLookAhead() {
            return lookAhead;
        }

        public void setLookAhead(Duration lookAhead) {
            this.lookAhead = lookAhead;
        }

        public int getMaxCatchUpOccurrences() {
            return maxCatchUpOccurrences;
        }

        public void setMaxCatchUpOccurrences(int maxCatchUpOccurrences) {
            this.maxCatchUpOccurrences = maxCatchUpOccurrences;
        }

        public Duration getLeaseDuration() {
            return leaseDuration;
        }

        public void setLeaseDuration(Duration leaseDuration) {
            this.leaseDuration = leaseDuration;
        }
    }
}
