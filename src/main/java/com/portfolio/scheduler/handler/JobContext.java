package com.portfolio.scheduler.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.scheduler.domain.Job;
import java.util.Map;

/**
 * What a handler is given.
 *
 * <p>{@code attempt} is exposed deliberately: a handler may reasonably behave differently on a
 * retry — logging more, skipping an optional enrichment step, or falling back to a slower but more
 * reliable path. Hiding it would force handlers to be blind to their own retry history.
 */
public record JobContext(String jobId, String jobType, String payloadJson, int attempt,
                         int maxAttempts, ObjectMapper objectMapper) {

    static JobContext from(Job job, ObjectMapper objectMapper) {
        return new JobContext(job.getId(), job.getJobType(), job.getPayload(),
                job.getAttempts(), job.getMaxAttempts(), objectMapper);
    }

    /** Deserialises the payload into a typed object. */
    public <T> T payloadAs(Class<T> type) {
        try {
            return objectMapper.readValue(payloadJson, type);
        } catch (Exception e) {
            // A payload that cannot be parsed will never parse. Surfacing it as permanent avoids
            // burning the whole retry budget on a message that is structurally broken.
            throw new PermanentJobException("Unparseable payload for job " + jobId, e);
        }
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> payloadAsMap() {
        return payloadAs(Map.class);
    }

    /** True when this is the final permitted attempt — useful for last-ditch fallback logic. */
    public boolean isLastAttempt() {
        return attempt >= maxAttempts;
    }
}
