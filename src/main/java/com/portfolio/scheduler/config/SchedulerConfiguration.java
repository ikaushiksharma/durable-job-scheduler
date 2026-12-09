package com.portfolio.scheduler.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.portfolio.scheduler.queue.BackoffPolicy;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

@Configuration
public class SchedulerConfiguration {

    /**
     * Injected so tests can advance time instantly.
     *
     * <p>Nearly everything in this service is a function of the clock: eligibility ({@code run_at}),
     * lease expiry, backoff, cron occurrences. Testing "a lease expires after 5 minutes" against the
     * real clock would mean waiting five minutes and still being flaky.
     */
    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public BackoffPolicy backoffPolicy(SchedulerProperties properties) {
        var backoff = properties.getBackoff();
        return new BackoffPolicy(backoff.getBase(), backoff.getMax(), backoff.getMultiplier());
    }

    @Bean
    @Primary
    public ObjectMapper schedulerObjectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }
}
