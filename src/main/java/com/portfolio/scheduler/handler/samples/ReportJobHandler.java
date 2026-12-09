package com.portfolio.scheduler.handler.samples;

import com.portfolio.scheduler.handler.JobContext;
import com.portfolio.scheduler.handler.JobHandler;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** A long-running job, showing why the lease duration is per handler rather than global. */
@Component
public class ReportJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(ReportJobHandler.class);

    @Override
    public String jobType() {
        return "generate-report";
    }

    @Override
    public Duration leaseDuration() {
        // Report generation legitimately takes minutes. With the 60s lease used for email, the
        // reaper would decide this worker had died and hand the job to another one WHILE IT IS
        // STILL RUNNING -- producing two concurrent executions and two reports.
        return Duration.ofMinutes(30);
    }

    @Override
    public void handle(JobContext context) {
        log.info("Generating report for job {} (attempt {})", context.jobId(), context.attempt());
    }
}
