package com.portfolio.scheduler.handler.samples;

import com.portfolio.scheduler.handler.JobContext;
import com.portfolio.scheduler.handler.JobHandler;
import com.portfolio.scheduler.handler.PermanentJobException;
import java.time.Duration;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * A representative handler, showing the failure classification a real one must make.
 *
 * <p>Note the two distinct rejections: a missing recipient is <em>permanent</em> (the payload will
 * never grow a "to" field), while a transport failure is transient. Getting that distinction right
 * is what stops the queue burning its entire retry budget on messages that can never be delivered.
 */
@Component
public class EmailJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(EmailJobHandler.class);

    @Override
    public String jobType() {
        return "send-email";
    }

    @Override
    public Duration leaseDuration() {
        // An SMTP send is fast. A short lease means a dead worker's jobs are recovered in seconds
        // rather than minutes.
        return Duration.ofSeconds(60);
    }

    @Override
    public void handle(JobContext context) {
        Map<String, Object> payload = context.payloadAsMap();

        String recipient = (String) payload.get("to");
        if (recipient == null || recipient.isBlank()) {
            // PERMANENT: no amount of retrying will add a recipient to this payload.
            throw new PermanentJobException("Email job " + context.jobId() + " has no recipient");
        }

        // A real handler would deduplicate on a message id here, because at-least-once delivery
        // means this method can legitimately run twice for the same job.
        log.info("Sending email to {} (attempt {}/{})",
                recipient, context.attempt(), context.maxAttempts());
    }
}
